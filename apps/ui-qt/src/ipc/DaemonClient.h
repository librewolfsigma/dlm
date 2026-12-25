#pragma once

#include <QHash>
#include <QJsonObject>
#include <QLocalSocket>
#include <QObject>
#include <QTimer>
#include <functional>

class DaemonClient : public QObject {
    Q_OBJECT
public:
    using ReplyCallback = std::function<void(bool ok, const QJsonObject& payload, const QString& err)>;

    explicit DaemonClient(QObject* parent = nullptr);

    void start();
    bool isReady() const { return ready_; }
    void sendRequest(const QJsonObject& request, ReplyCallback cb = {});

signals:
    void connectionChanged(bool connected);
    void eventReceived(const QJsonObject& eventObj);

private slots:
    void onConnected();
    void onDisconnected();
    void onReadyRead();
    void tryConnect();

private:
    void spawnDaemonIfNeeded();
    QString readToken() const;
    static QString resolveServerName();
    static QString resolveTokenPath();
    void failAllPending(const QString& reason);

    QLocalSocket* socket_ = nullptr;
    QTimer* retryTimer_ = nullptr;
    QByteArray rxBuf_;
    QString token_;
    quint64 nextId_ = 1;
    bool ready_ = false;
    bool triedSpawn_ = false;
    // Capped reconnect backoff: 500ms -> 1s -> 2s -> 5s (reset on connect).
    int retryDelayMs_ = 500;
    QHash<quint64, ReplyCallback> pending_;
};
