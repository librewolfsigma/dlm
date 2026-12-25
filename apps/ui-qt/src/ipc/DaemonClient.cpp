#include "DaemonClient.h"
#include "ProtocolTypes.h"

#include <QCoreApplication>
#include <QDir>
#include <QFile>
#include <QJsonDocument>
#include <QProcess>
#include <QtEndian>

// `::getuid()` for the long-socket-path fallback (matches dlm-ipc's uid).
#if defined(Q_OS_UNIX) && !defined(Q_OS_MACOS)
#include <unistd.h>
#endif

DaemonClient::DaemonClient(QObject* parent) : QObject(parent) {
    socket_ = new QLocalSocket(this);
    retryTimer_ = new QTimer(this);
    retryTimer_->setInterval(retryDelayMs_);

    connect(socket_, &QLocalSocket::connected, this, &DaemonClient::onConnected);
    connect(socket_, &QLocalSocket::disconnected, this, &DaemonClient::onDisconnected);
    connect(socket_, &QLocalSocket::readyRead, this, &DaemonClient::onReadyRead);
    connect(socket_, &QLocalSocket::errorOccurred, this, [this](QLocalSocket::LocalSocketError) {
        if (!ready_) {
            spawnDaemonIfNeeded();
            if (!retryTimer_->isActive()) retryTimer_->start();
        }
    });
    connect(retryTimer_, &QTimer::timeout, this, &DaemonClient::tryConnect);
}

void DaemonClient::start() {
    // Manual (re)start: allow the daemon auto-spawn to be attempted again
    // and begin reconnecting at the base backoff.
    triedSpawn_ = false;
    retryDelayMs_ = 500;
    retryTimer_->setInterval(retryDelayMs_);
    spawnDaemonIfNeeded();
    tryConnect();
}

QString DaemonClient::resolveTokenPath() {
#ifdef Q_OS_WIN
    QByteArray base = qgetenv("LOCALAPPDATA");
    if (base.isEmpty()) base = QDir::tempPath().toUtf8();
    return QDir(QString::fromLocal8Bit(base)).filePath(QStringLiteral("dlm/ipc.token"));
#elif defined(Q_OS_MACOS)
    return QDir::home().filePath(QStringLiteral("Library/Application Support/dlm/ipc.token"));
#else
    QByteArray xdg = qgetenv("XDG_STATE_HOME");
    QString base = (!xdg.isEmpty() && QDir::isAbsolutePath(QString::fromLocal8Bit(xdg)))
                       ? QString::fromLocal8Bit(xdg)
                       : QDir::home().filePath(QStringLiteral(".local/state"));
    return QDir(base).filePath(QStringLiteral("dlm/ipc.token"));
#endif
}

QString DaemonClient::resolveServerName() {
#ifdef Q_OS_WIN
    QString raw = QString::fromLocal8Bit(qgetenv("USERNAME"));
    QString safe;
    for (QChar ch : raw) {
        if (ch.isLetterOrNumber() && ch.unicode() < 128) safe.append(ch);
        else if (ch == QLatin1Char('_') || ch == QLatin1Char('-')) safe.append(ch);
        if (safe.size() >= 32) break;
    }
    if (safe.isEmpty()) safe = QStringLiteral("user");
    return QStringLiteral("dlm-ipc-%1-v1").arg(safe);
#elif defined(Q_OS_MACOS)
    return QDir::home().filePath(QStringLiteral("Library/Application Support/dlm/daemon.sock"));
#else
    QByteArray rt = qgetenv("XDG_RUNTIME_DIR");
    QString dir;
    if (!rt.isEmpty() && QDir::isAbsolutePath(QString::fromLocal8Bit(rt))) {
        dir = QDir(QString::fromLocal8Bit(rt)).filePath(QStringLiteral("dlm"));
    } else {
        QByteArray xdg = qgetenv("XDG_STATE_HOME");
        QString base = (!xdg.isEmpty() && QDir::isAbsolutePath(QString::fromLocal8Bit(xdg)))
                           ? QString::fromLocal8Bit(xdg)
                           : QDir::home().filePath(QStringLiteral(".local/state"));
        dir = QDir(base).filePath(QStringLiteral("dlm"));
    }
    QString sock = QDir(dir).filePath(QStringLiteral("daemon.sock"));
    if (sock.toUtf8().size() < 100) return sock;
    // P0: `qgetenv("UID")` is almost never exported on Linux — it silently
    // fell back to "0" (root). Read the real uid instead, exactly matching
    // dlm-ipc's `/tmp/dlm-<uid>/daemon.sock` fallback.
#if defined(Q_OS_UNIX) && !defined(Q_OS_MACOS)
    return QStringLiteral("/tmp/dlm-%1/daemon.sock").arg(QString::number(static_cast<qint64>(::getuid())));
#else
    return sock;
#endif
#endif
}

QString DaemonClient::readToken() const {
    QFile f(resolveTokenPath());
    if (!f.open(QIODevice::ReadOnly)) return {};
    return QString::fromUtf8(f.readAll()).trimmed();
}

void DaemonClient::spawnDaemonIfNeeded() {
    if (triedSpawn_) return;
    triedSpawn_ = true;
    const QString binName =
#ifdef Q_OS_WIN
        QStringLiteral("dlm-daemon.exe");
#else
        QStringLiteral("dlm-daemon");
#endif
    const QString path = QDir(QCoreApplication::applicationDirPath()).filePath(binName);
    if (QFile::exists(path)) {
        QProcess::startDetached(path, {});
    }
}

void DaemonClient::tryConnect() {
    if (socket_->state() == QLocalSocket::ConnectedState ||
        socket_->state() == QLocalSocket::ConnectingState) {
        return;
    }
    token_ = readToken();
    socket_->connectToServer(resolveServerName());
}

void DaemonClient::onConnected() {
    token_ = readToken();
    rxBuf_.clear();
    retryTimer_->stop();
    retryDelayMs_ = 500;
    retryTimer_->setInterval(retryDelayMs_);

    QJsonObject hs;
    hs.insert(QStringLiteral("type"), QStringLiteral("handshake"));
    hs.insert(QStringLiteral("protocol_version"), static_cast<int>(kDlmProtocolVersion));
    hs.insert(QStringLiteral("client_name"), QStringLiteral("dlm-ui-qt"));
    hs.insert(QStringLiteral("subscribe_events"), true);

    sendRequest(hs, [this](bool ok, const QJsonObject&, const QString&) {
        ready_ = ok;
        emit connectionChanged(ok);
        if (!ok) {
            socket_->disconnectFromServer();
        }
    });
}

void DaemonClient::onDisconnected() {
    ready_ = false;
    rxBuf_.clear();
    failAllPending(QStringLiteral("daemon disconnected"));
    emit connectionChanged(false);
    // Capped exponential backoff: 500ms -> 1s -> 2s -> 5s (never higher).
    retryDelayMs_ = qMin(retryDelayMs_ * 2, 5000);
    retryTimer_->setInterval(retryDelayMs_);
    if (!retryTimer_->isActive()) retryTimer_->start();
}

void DaemonClient::failAllPending(const QString& reason) {
    auto copy = std::move(pending_);
    pending_.clear();
    for (auto it = copy.begin(); it != copy.end(); ++it) {
        if (it.value()) it.value()(false, {}, reason);
    }
}

void DaemonClient::sendRequest(const QJsonObject& request, ReplyCallback cb) {
    if (socket_->state() != QLocalSocket::ConnectedState) {
        if (cb) cb(false, {}, QStringLiteral("daemon offline"));
        return;
    }
    const quint64 id = nextId_++;
    QJsonObject env;
    env.insert(QStringLiteral("id"), static_cast<qint64>(id));
    env.insert(QStringLiteral("token"), token_);
    env.insert(QStringLiteral("request"), request);

    const QByteArray payload = QJsonDocument(env).toJson(QJsonDocument::Compact);
    if (static_cast<quint32>(payload.size()) > kMaxIpcFrameBytes) {
        if (cb) cb(false, {}, QStringLiteral("frame too large"));
        return;
    }

    char hdr[4];
    qToLittleEndian<quint32>(static_cast<quint32>(payload.size()), hdr);
    if (cb) pending_.insert(id, std::move(cb));
    socket_->write(hdr, 4);
    socket_->write(payload);
    socket_->flush();
}

void DaemonClient::onReadyRead() {
    rxBuf_.append(socket_->readAll());

    while (rxBuf_.size() >= 4) {
        const quint32 len = qFromLittleEndian<quint32>(rxBuf_.constData());
        if (len == 0 || len > kMaxIpcFrameBytes) {
            socket_->abort();
            return;
        }
        if (static_cast<quint32>(rxBuf_.size() - 4) < len) return;

        const QByteArray payload = rxBuf_.mid(4, static_cast<int>(len));
        rxBuf_.remove(0, 4 + static_cast<int>(len));

        const auto doc = QJsonDocument::fromJson(payload);
        if (!doc.isObject()) continue;
        const QJsonObject root = doc.object();
        const QString kind = root.value(QStringLiteral("kind")).toString();

        if (kind == QStringLiteral("event")) {
            emit eventReceived(root);
        } else if (kind == QStringLiteral("response")) {
            const quint64 id = static_cast<quint64>(root.value(QStringLiteral("id")).toInteger());
            const QJsonObject resObj = root.value(QStringLiteral("result")).toObject();
            auto cb = pending_.take(id);
            if (!cb) continue;
            // Rust Result<Response, ProtocolError> serializes externally tagged as {"Ok":...} / {"Err":...}.
            if (resObj.contains(QStringLiteral("Ok"))) {
                cb(true, resObj.value(QStringLiteral("Ok")).toObject(), {});
            } else {
                const QJsonObject errObj = resObj.value(QStringLiteral("Err")).toObject();
                cb(false, errObj, errObj.value(QStringLiteral("message")).toString());
            }
        }
    }
}
