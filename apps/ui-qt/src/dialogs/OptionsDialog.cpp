#include "OptionsDialog.h"
#include "i18n/LocaleManager.h"

#include <QDateTime>
#include <QFileDialog>
#include <QFormLayout>
#include <QHBoxLayout>
#include <QJsonArray>
#include <QStringList>
#include <QHeaderView>
#include <QLabel>
#include <QListWidget>
#include <QPushButton>
#include <QTableWidget>
#include <QTabWidget>
#include <QVBoxLayout>

OptionsDialog::OptionsDialog(const QJsonObject& currentSettings, DaemonClient* client, QWidget* parent)
    : QDialog(parent), base_(currentSettings), client_(client) {
    const auto& loc = LocaleManager::instance();
    setWindowTitle(loc.t(QStringLiteral("dialog.options.title")));
    resize(520, 420);

    // ---- General tab ----
    saveDirEdit_ = new QLineEdit(base_.value(QStringLiteral("default_save_dir")).toString(), this);
    saveDirEdit_->setLayoutDirection(Qt::LeftToRight);
    auto* browse = new QPushButton(loc.t(QStringLiteral("dialog.add_url.browse")), this);
    connect(browse, &QPushButton::clicked, this, [this]() {
        const QString d = QFileDialog::getExistingDirectory(this, {}, saveDirEdit_->text());
        if (!d.isEmpty()) saveDirEdit_->setText(d);
    });
    auto* dirRow = new QHBoxLayout();
    dirRow->addWidget(saveDirEdit_, 1);
    dirRow->addWidget(browse);

    langCombo_ = new QComboBox(this);
    langCombo_->addItem(loc.t(QStringLiteral("view.lang_en")), QStringLiteral("en"));
    langCombo_->addItem(loc.t(QStringLiteral("view.lang_fa")), QStringLiteral("fa"));
    const int li = langCombo_->findData(base_.value(QStringLiteral("locale")).toString(QStringLiteral("en")));
    if (li >= 0) langCombo_->setCurrentIndex(li);

    themeCombo_ = new QComboBox(this);
    themeCombo_->addItem(loc.t(QStringLiteral("dialog.options.theme_light")), QStringLiteral("classic_light"));
    themeCombo_->addItem(loc.t(QStringLiteral("dialog.options.theme_dark")), QStringLiteral("classic_dark"));
    const int ti = themeCombo_->findData(base_.value(QStringLiteral("theme")).toString(QStringLiteral("classic_light")));
    if (ti >= 0) themeCombo_->setCurrentIndex(ti);

    closeToTrayChk_ = new QCheckBox(loc.t(QStringLiteral("dialog.options.close_to_tray")), this);
    closeToTrayChk_->setChecked(base_.value(QStringLiteral("close_to_tray")).toBool(true));

    startMinimizedChk_ = new QCheckBox(loc.t(QStringLiteral("dialog.options.start_minimized")), this);
    startMinimizedChk_->setChecked(base_.value(QStringLiteral("start_minimized")).toBool(false));

    auto* generalForm = new QFormLayout();
    generalForm->addRow(loc.t(QStringLiteral("dialog.options.save_dir")), dirRow);
    generalForm->addRow(loc.t(QStringLiteral("dialog.options.language")), langCombo_);
    generalForm->addRow(loc.t(QStringLiteral("dialog.options.theme")), themeCombo_);
    generalForm->addRow(QString(), closeToTrayChk_);
    generalForm->addRow(QString(), startMinimizedChk_);

    auto* generalPane = new QWidget(this);
    auto* generalLayout = new QVBoxLayout(generalPane);
    generalLayout->addLayout(generalForm);
    generalLayout->addStretch(1);

    // ---- Connection tab ----
    connsSpin_ = new QSpinBox(this);
    connsSpin_->setRange(1, 32);
    connsSpin_->setValue(base_.value(QStringLiteral("default_connections_per_job")).toInt(8));

    maxJobsSpin_ = new QSpinBox(this);
    maxJobsSpin_->setRange(1, 64);
    maxJobsSpin_->setValue(base_.value(QStringLiteral("max_active_jobs")).toInt(3));

    limitKbSpin_ = new QSpinBox(this);
    limitKbSpin_->setRange(0, 1024 * 1024);
    const double curBps = base_.value(QStringLiteral("global_speed_limit_bps")).toDouble(0);
    limitKbSpin_->setValue(static_cast<int>(curBps / 1024.0));

    http1Chk_ = new QCheckBox(loc.t(QStringLiteral("dialog.options.http1")), this);
    http1Chk_->setChecked(base_.value(QStringLiteral("force_http1_for_segments")).toBool(true));

    uaEdit_ = new QLineEdit(base_.value(QStringLiteral("user_agent")).toString(), this);
    uaEdit_->setLayoutDirection(Qt::LeftToRight);
    uaEdit_->setPlaceholderText(QStringLiteral("Mozilla/5.0 (compatible; Seaway/0.1)"));

    minDiskMbSpin_ = new QSpinBox(this);
    minDiskMbSpin_->setRange(0, 1024 * 1024);
    const double minDiskBytes = base_.value(QStringLiteral("min_free_disk_bytes")).toDouble(256 * 1024 * 1024);
    minDiskMbSpin_->setValue(static_cast<int>(minDiskBytes / (1024.0 * 1024.0)));

    auto* connForm = new QFormLayout();
    connForm->addRow(loc.t(QStringLiteral("dialog.options.conns")), connsSpin_);
    connForm->addRow(loc.t(QStringLiteral("dialog.options.max_jobs")), maxJobsSpin_);
    connForm->addRow(loc.t(QStringLiteral("dialog.options.limit_bps")), limitKbSpin_);
    connForm->addRow(loc.t(QStringLiteral("dialog.options.min_free_disk")), minDiskMbSpin_);
    connForm->addRow(QString(), http1Chk_);
    connForm->addRow(loc.t(QStringLiteral("dialog.options.user_agent")), uaEdit_);

    auto* connPane = new QWidget(this);
    auto* connLayout = new QVBoxLayout(connPane);
    connLayout->addLayout(connForm);
    connLayout->addStretch(1);

    // ---- Proxy tab (Wave 1) ----
    const QJsonObject proxyCfg = base_.value(QStringLiteral("proxy")).toObject();

    proxyModeCombo_ = new QComboBox(this);
    proxyModeCombo_->addItem(loc.t(QStringLiteral("dialog.options.proxy_mode_none")), QStringLiteral("none"));
    proxyModeCombo_->addItem(loc.t(QStringLiteral("dialog.options.proxy_mode_system")), QStringLiteral("system"));
    proxyModeCombo_->addItem(loc.t(QStringLiteral("dialog.options.proxy_mode_http")), QStringLiteral("http"));
    proxyModeCombo_->addItem(loc.t(QStringLiteral("dialog.options.proxy_mode_socks5")), QStringLiteral("socks5"));
    const QString curMode = proxyCfg.value(QStringLiteral("mode")).toString(QStringLiteral("system"));
    const int mi = proxyModeCombo_->findData(curMode);
    if (mi >= 0) proxyModeCombo_->setCurrentIndex(mi);

    proxyHostEdit_ = new QLineEdit(proxyCfg.value(QStringLiteral("host")).toString(), this);
    proxyHostEdit_->setLayoutDirection(Qt::LeftToRight);
    proxyHostEdit_->setPlaceholderText(QStringLiteral("proxy.example.com"));

    proxyPortSpin_ = new QSpinBox(this);
    proxyPortSpin_->setRange(0, 65535);
    proxyPortSpin_->setValue(proxyCfg.value(QStringLiteral("port")).toInt(0));

    proxyUserEdit_ = new QLineEdit(proxyCfg.value(QStringLiteral("username")).toString(), this);
    proxyUserEdit_->setLayoutDirection(Qt::LeftToRight);

    proxyPassEdit_ = new QLineEdit(proxyCfg.value(QStringLiteral("password")).toString(), this);
    proxyPassEdit_->setEchoMode(QLineEdit::Password);
    proxyPassEdit_->setLayoutDirection(Qt::LeftToRight);

    proxyBypassEdit_ = new QLineEdit(
        proxyCfg.value(QStringLiteral("bypass_hosts")).toString(
            QStringLiteral("localhost, 127.0.0.1, .local")),
        this);
    proxyBypassEdit_->setLayoutDirection(Qt::LeftToRight);

    proxyRemoteDnsChk_ = new QCheckBox(loc.t(QStringLiteral("dialog.options.proxy_remote_dns")), this);
    proxyRemoteDnsChk_->setChecked(proxyCfg.value(QStringLiteral("remote_dns")).toBool(true));

    auto* proxyForm = new QFormLayout();
    proxyForm->addRow(loc.t(QStringLiteral("dialog.options.proxy_mode")), proxyModeCombo_);
    proxyForm->addRow(loc.t(QStringLiteral("dialog.options.proxy_host")), proxyHostEdit_);
    proxyForm->addRow(loc.t(QStringLiteral("dialog.options.proxy_port")), proxyPortSpin_);
    proxyForm->addRow(loc.t(QStringLiteral("dialog.options.proxy_username")), proxyUserEdit_);
    proxyForm->addRow(loc.t(QStringLiteral("dialog.options.proxy_password")), proxyPassEdit_);
    proxyForm->addRow(loc.t(QStringLiteral("dialog.options.proxy_bypass")), proxyBypassEdit_);
    proxyForm->addRow(QString(), proxyRemoteDnsChk_);

    auto* proxyPane = new QWidget(this);
    auto* proxyLayout = new QVBoxLayout(proxyPane);
    proxyLayout->addLayout(proxyForm);
    proxyLayout->addStretch(1);

    // ---- Host Rules tab (read-only view of learned caps) ----
    hostsHint_ = new QLabel(loc.t(QStringLiteral("dialog.options.hosts_hint")), this);
    hostsHint_->setWordWrap(true);
    hostsTable_ = new QTableWidget(0, 3, this);
    hostsTable_->setHorizontalHeaderItem(0, new QTableWidgetItem(loc.t(QStringLiteral("col.filename"))));
    hostsTable_->setHorizontalHeaderItem(1, new QTableWidgetItem(loc.t(QStringLiteral("dialog.add_url.connections"))));
    hostsTable_->setHorizontalHeaderItem(2, new QTableWidgetItem(loc.t(QStringLiteral("col.added"))));
    hostsTable_->verticalHeader()->setVisible(false);
    hostsTable_->setEditTriggers(QAbstractItemView::NoEditTriggers);
    hostsTable_->horizontalHeader()->setStretchLastSection(true);

    auto* hostsPane = new QWidget(this);
    auto* hostsLayout = new QVBoxLayout(hostsPane);
    hostsLayout->addWidget(hostsHint_);
    hostsLayout->addWidget(hostsTable_, 1);

    // ---- Categories tab (read-only view) ----
    categoriesHint_ = new QLabel(loc.t(QStringLiteral("dialog.options.categories_hint")), this);
    categoriesHint_->setWordWrap(true);
    categoriesList_ = new QListWidget(this);

    auto* catsPane = new QWidget(this);
    auto* catsLayout = new QVBoxLayout(catsPane);
    catsLayout->addWidget(categoriesHint_);
    catsLayout->addWidget(categoriesList_, 1);

    tabs_ = new QTabWidget(this);
    tabs_->addTab(generalPane, loc.t(QStringLiteral("dialog.options.tab_general")));
    tabs_->addTab(connPane, loc.t(QStringLiteral("dialog.options.tab_connection")));
    tabs_->addTab(proxyPane, loc.t(QStringLiteral("dialog.options.tab_proxy")));
    tabs_->addTab(hostsPane, loc.t(QStringLiteral("dialog.options.tab_hosts")));
    tabs_->addTab(catsPane, loc.t(QStringLiteral("dialog.options.tab_categories")));

    auto* okBtn = new QPushButton(loc.t(QStringLiteral("dialog.ok")), this);
    okBtn->setDefault(true);
    auto* cancelBtn = new QPushButton(loc.t(QStringLiteral("dialog.cancel")), this);
    connect(okBtn, &QPushButton::clicked, this, &QDialog::accept);
    connect(cancelBtn, &QPushButton::clicked, this, &QDialog::reject);

    auto* btns = new QHBoxLayout();
    btns->addStretch(1);
    btns->addWidget(okBtn);
    btns->addWidget(cancelBtn);

    auto* root = new QVBoxLayout(this);
    root->addWidget(tabs_, 1);
    root->addLayout(btns);

    loadHostRules();
    loadCategories();
}

void OptionsDialog::loadHostRules() {
    if (!client_) return;
    QJsonObject req;
    req.insert(QStringLiteral("type"), QStringLiteral("list_host_rules"));
    client_->sendRequest(req, [this](bool ok, const QJsonObject& payload, const QString&) {
        if (!ok) return;
        const QJsonArray items = payload.value(QStringLiteral("items")).toArray();
        hostsTable_->setRowCount(items.size());
        int row = 0;
        for (const auto& v : items) {
            const QJsonObject r = v.toObject();
            const QString host = r.value(QStringLiteral("host")).toString();
            const int cap = r.value(QStringLiteral("max_connections")).toInt(0);
            const qint64 ts = static_cast<qint64>(r.value(QStringLiteral("last_429_at")).toDouble(0));
            const QString when = ts > 0
                                     ? QDateTime::fromSecsSinceEpoch(ts).toString(QStringLiteral("yyyy-MM-dd HH:mm"))
                                     : QStringLiteral("-");
            hostsTable_->setItem(row, 0, new QTableWidgetItem(host));
            hostsTable_->setItem(row, 1, new QTableWidgetItem(QString::number(cap)));
            hostsTable_->setItem(row, 2, new QTableWidgetItem(when));
            ++row;
        }
    });
}

void OptionsDialog::loadCategories() {
    if (!client_) return;
    QJsonObject req;
    req.insert(QStringLiteral("type"), QStringLiteral("list_categories"));
    client_->sendRequest(req, [this](bool ok, const QJsonObject& payload, const QString&) {
        if (!ok) return;
        const QJsonArray items = payload.value(QStringLiteral("items")).toArray();
        for (const auto& v : items) {
            const QJsonObject c = v.toObject();
            const QString name = c.value(QStringLiteral("name_key")).toString();
            QStringList exts;
            const QJsonArray extArr = c.value(QStringLiteral("extensions")).toArray();
            exts.reserve(extArr.size());
            for (const auto& e : extArr) exts << e.toString();
            categoriesList_->addItem(QStringLiteral("%1  [%2]").arg(name, exts.join(QStringLiteral(", "))));
        }
    });
}

QJsonObject OptionsDialog::updatedSettings() const {
    QJsonObject out = base_;
    out.insert(QStringLiteral("default_save_dir"), saveDirEdit_->text().trimmed());
    out.insert(QStringLiteral("locale"), langCombo_->currentData().toString());
    out.insert(QStringLiteral("theme"), themeCombo_->currentData().toString());
    out.insert(QStringLiteral("close_to_tray"), closeToTrayChk_->isChecked());
    out.insert(QStringLiteral("start_minimized"), startMinimizedChk_->isChecked());
    out.insert(QStringLiteral("default_connections_per_job"), connsSpin_->value());
    out.insert(QStringLiteral("max_active_jobs"), maxJobsSpin_->value());
    if (limitKbSpin_->value() <= 0) {
        out.insert(QStringLiteral("global_speed_limit_bps"), QJsonValue::Null);
    } else {
        out.insert(QStringLiteral("global_speed_limit_bps"), static_cast<qint64>(limitKbSpin_->value()) * 1024);
    }
    out.insert(QStringLiteral("force_http1_for_segments"), http1Chk_->isChecked());
    out.insert(QStringLiteral("user_agent"), uaEdit_->text().trimmed());
    out.insert(QStringLiteral("min_free_disk_bytes"),
               static_cast<qint64>(minDiskMbSpin_->value()) * 1024 * 1024);

    // Wave 1: proxy settings object mirrored 1:1 by dlm_proto::settings::ProxySettings.
    QJsonObject proxy;
    proxy.insert(QStringLiteral("mode"), proxyModeCombo_->currentData().toString());
    proxy.insert(QStringLiteral("host"), proxyHostEdit_->text().trimmed());
    proxy.insert(QStringLiteral("port"), proxyPortSpin_->value());
    const QString proxyUser = proxyUserEdit_->text().trimmed();
    proxy.insert(QStringLiteral("username"), proxyUser.isEmpty() ? QJsonValue() : QJsonValue(proxyUser));
    const QString proxyPass = proxyPassEdit_->text();
    proxy.insert(QStringLiteral("password"), proxyPass.isEmpty() ? QJsonValue() : QJsonValue(proxyPass));
    proxy.insert(QStringLiteral("bypass_hosts"), proxyBypassEdit_->text().trimmed());
    proxy.insert(QStringLiteral("remote_dns"), proxyRemoteDnsChk_->isChecked());
    out.insert(QStringLiteral("proxy"), proxy);
    return out;
}
