#include "MainWindow.h"
#include "delegates/BidiTextDelegate.h"
#include "delegates/ProgressDelegate.h"
#include "dialogs/AddUrlDialog.h"
#include "dialogs/BatchGrabberDialog.h"
#include "dialogs/MediaGrabDialog.h"
#include "dialogs/OptionsDialog.h"
#include "dialogs/SchedulerDialog.h"
#include "i18n/LocaleManager.h"

#include <QActionGroup>
#include <QApplication>
#include <QCheckBox>
#include <QClipboard>
#include <QCloseEvent>
#include <QDesktopServices>
#include <QDir>
#include <QFile>
#include <QFont>
#include <QHeaderView>
#include <QLineEdit>
#include <QMenu>
#include <QMenuBar>
#include <QMessageBox>
#include <QPair>
#include <QSettings>

#include <QSplitter>
#include <QStatusBar>
#include <QTimer>
#include <QUrl>

MainWindow::MainWindow(DaemonClient* client, QWidget* parent)
    : QMainWindow(parent), client_(client) {
    resize(980, 560);
    setWindowIcon(QIcon(QStringLiteral(":/icons/seaway.svg")));
    restoreUiState();

    buildUi();
    setupTray();
    applyTheme(currentTheme_);
    retranslateUi();

    connect(client_, &DaemonClient::connectionChanged, this, &MainWindow::onConnectionChanged);
    connect(client_, &DaemonClient::eventReceived, this, &MainWindow::onEventReceived);
    connect(&LocaleManager::instance(), &LocaleManager::languageChanged, this, [this](const QString&, bool rtl) {
        QApplication::setLayoutDirection(rtl ? Qt::RightToLeft : Qt::LeftToRight);
        // RTL splitter fix: force Qt to re-layout the splitter handle/child order
        // by toggling orientation and re-applying the persisted sizes.
        if (splitter_) {
            splitter_->setLayoutDirection(rtl ? Qt::RightToLeft : Qt::LeftToRight);
            splitter_->setOrientation(Qt::Vertical);
            splitter_->setOrientation(Qt::Horizontal);
            restoreSplitterSizes();
        }
        retranslateUi();
        model_->notifyLocaleChanged();
    });
}

void MainWindow::buildUi() {
    menuTasks_ = menuBar()->addMenu(QString());
    menuView_ = menuBar()->addMenu(QString());
    menuHelp_ = menuBar()->addMenu(QString());

    actAdd_ = new QAction(QIcon(QStringLiteral(":/icons/add.svg")), QString(), this);
    actResume_ = new QAction(QIcon(QStringLiteral(":/icons/resume.svg")), QString(), this);
    actStop_ = new QAction(QIcon(QStringLiteral(":/icons/stop.svg")), QString(), this);
    actStopAll_ = new QAction(QIcon(QStringLiteral(":/icons/stop_all.svg")), QString(), this);
    actDelete_ = new QAction(QIcon(QStringLiteral(":/icons/delete.svg")), QString(), this);
    actDeleteDone_ = new QAction(QIcon(QStringLiteral(":/icons/delete_done.svg")), QString(), this);
    actOptions_ = new QAction(QIcon(QStringLiteral(":/icons/options.svg")), QString(), this);
    actStartQueue_ = new QAction(QIcon(QStringLiteral(":/icons/queue_start.svg")), QString(), this);
    actStopQueue_ = new QAction(QIcon(QStringLiteral(":/icons/queue_stop.svg")), QString(), this);
    actBatch_ = new QAction(QIcon(QStringLiteral(":/icons/batch.svg")), QString(), this);
    actScheduler_ = new QAction(QIcon(QStringLiteral(":/icons/scheduler.svg")), QString(), this);
    actMedia_ = new QAction(QIcon(QStringLiteral(":/icons/media.svg")), QString(), this);

    connect(actAdd_, &QAction::triggered, this, &MainWindow::onAddUrl);
    connect(actResume_, &QAction::triggered, this, &MainWindow::onResumeSelected);
    connect(actStop_, &QAction::triggered, this, &MainWindow::onStopSelected);
    connect(actStopAll_, &QAction::triggered, this, &MainWindow::onStopAll);
    connect(actDelete_, &QAction::triggered, this, &MainWindow::onDeleteSelected);
    connect(actDeleteDone_, &QAction::triggered, this, &MainWindow::onDeleteCompleted);
    connect(actOptions_, &QAction::triggered, this, &MainWindow::onOpenOptions);
    connect(actStartQueue_, &QAction::triggered, this, [this]() { onToggleQueue(true); });
    connect(actStopQueue_, &QAction::triggered, this, [this]() { onToggleQueue(false); });
    connect(actBatch_, &QAction::triggered, this, &MainWindow::onBatchGrab);
    connect(actScheduler_, &QAction::triggered, this, &MainWindow::onScheduler);
    connect(actMedia_, &QAction::triggered, this, &MainWindow::onMediaGrab);

    menuTasks_->addAction(actAdd_);
    menuTasks_->addSeparator();
    menuTasks_->addAction(actBatch_);
    menuTasks_->addAction(actScheduler_);
    menuTasks_->addAction(actMedia_);
    menuTasks_->addSeparator();
    menuTasks_->addAction(actResume_);
    menuTasks_->addAction(actStop_);
    menuTasks_->addAction(actStopAll_);
    menuTasks_->addSeparator();
    menuTasks_->addAction(actDelete_);
    menuTasks_->addAction(actDeleteDone_);
    menuTasks_->addSeparator();
    menuTasks_->addAction(actOptions_);

    actTheme_ = new QAction(QString(), this);
    connect(actTheme_, &QAction::triggered, this, [this]() {
        const QString next = (currentTheme_ == QStringLiteral("classic_light"))
                                 ? QStringLiteral("classic_dark")
                                 : QStringLiteral("classic_light");
        applyTheme(next);
    });
    menuView_->addAction(actTheme_);
    auto* actEn = menuView_->addAction(QStringLiteral("English (LTR)"));
    auto* actFa = menuView_->addAction(QStringLiteral("فارسی (RTL)"));
    connect(actEn, &QAction::triggered, this, [this]() { applyLanguage(QStringLiteral("en")); });
    connect(actFa, &QAction::triggered, this, [this]() { applyLanguage(QStringLiteral("fa")); });

    actAbout_ = new QAction(QString(), this);
    connect(actAbout_, &QAction::triggered, this, [this]() {
        const auto& loc = LocaleManager::instance();
        QMessageBox::about(this, loc.t(QStringLiteral("help.about")), loc.t(QStringLiteral("help.about_text")));
    });
    menuHelp_->addAction(actAbout_);

    toolbar_ = addToolBar(QStringLiteral("Main"));
    toolbar_->setMovable(false);
    toolbar_->setToolButtonStyle(Qt::ToolButtonTextUnderIcon);
    toolbar_->setIconSize(QSize(24, 24));
    toolbar_->addAction(actAdd_);
    toolbar_->addSeparator();
    toolbar_->addAction(actBatch_);
    toolbar_->addAction(actScheduler_);
    toolbar_->addAction(actMedia_);
    toolbar_->addSeparator();
    toolbar_->addAction(actResume_);
    toolbar_->addAction(actStop_);
    toolbar_->addAction(actStopAll_);
    toolbar_->addSeparator();
    toolbar_->addAction(actDelete_);
    toolbar_->addAction(actDeleteDone_);
    toolbar_->addSeparator();
    toolbar_->addAction(actOptions_);
    toolbar_->addSeparator();
    toolbar_->addAction(actStartQueue_);
    toolbar_->addAction(actStopQueue_);

    // Phase 6: debounced filename search box, right-aligned on the toolbar.
    auto* spacer = new QWidget(this);
    spacer->setSizePolicy(QSizePolicy::Expanding, QSizePolicy::Preferred);
    toolbar_->addWidget(spacer);
    searchEdit_ = new QLineEdit(this);
    searchEdit_->setClearButtonEnabled(true);
    searchEdit_->setMinimumWidth(170);
    searchEdit_->setMaximumWidth(280);
    toolbar_->addWidget(searchEdit_);
    searchTimer_ = new QTimer(this);
    searchTimer_->setSingleShot(true);
    searchTimer_->setInterval(300);
    connect(searchEdit_, &QLineEdit::textChanged, this, [this]() { searchTimer_->start(); });
    connect(searchTimer_, &QTimer::timeout, this, [this]() {
        proxy_->setSearch(searchEdit_->text());
    });

    tree_ = new QTreeWidget(this);
    tree_->setHeaderHidden(true);
    tree_->setMinimumWidth(180);
    tree_->setMaximumWidth(260);
    connect(tree_, &QTreeWidget::itemSelectionChanged, this, &MainWindow::onTreeSelectionChanged);

    model_ = new JobTableModel(this);
    proxy_ = new JobFilterProxy(this);
    proxy_->setSourceModel(model_);

    table_ = new QTableView(this);
    table_->setModel(proxy_);
    table_->setAlternatingRowColors(true);
    table_->setSelectionBehavior(QAbstractItemView::SelectRows);
    table_->setSelectionMode(QAbstractItemView::ExtendedSelection);
    table_->setSortingEnabled(true);
    table_->setContextMenuPolicy(Qt::CustomContextMenu);
    table_->setWordWrap(false);
    table_->verticalHeader()->setVisible(false);
    table_->verticalHeader()->setDefaultSectionSize(24);
    table_->horizontalHeader()->setStretchLastSection(true);
    table_->setItemDelegateForColumn(JobTableModel::ColFilename, new BidiTextDelegate(table_));
    table_->setItemDelegateForColumn(JobTableModel::ColProgress, new ProgressDelegate(table_));
    table_->setColumnWidth(JobTableModel::ColFilename, 310);
    table_->setColumnWidth(JobTableModel::ColSize, 88);
    table_->setColumnWidth(JobTableModel::ColStatus, 118);
    table_->setColumnWidth(JobTableModel::ColProgress, 108);
    table_->setColumnWidth(JobTableModel::ColSpeed, 96);
    table_->setColumnWidth(JobTableModel::ColEta, 82);

    connect(table_, &QTableView::customContextMenuRequested, this, &MainWindow::onTableContextMenu);
    connect(table_, &QTableView::doubleClicked, this, &MainWindow::onTableDoubleClicked);

    splitter_ = new QSplitter(Qt::Horizontal, this);
    splitter_->addWidget(tree_);
    splitter_->addWidget(table_);
    splitter_->setStretchFactor(0, 0);
    splitter_->setStretchFactor(1, 1);
    splitter_->setHandleWidth(6);
    restoreSplitterSizes();
    setCentralWidget(splitter_);

    stSummary_ = new QLabel(this);
    stSpeed_ = new QLabel(this);
    stLimit_ = new QLabel(this);
    stDisk_ = new QLabel(this);
    stDaemon_ = new QLabel(this);
    statusBar()->addWidget(stSummary_, 1);
    statusBar()->addPermanentWidget(stSpeed_);
    statusBar()->addPermanentWidget(stLimit_);
    statusBar()->addPermanentWidget(stDisk_);
    statusBar()->addPermanentWidget(stDaemon_);
}

void MainWindow::quitApp(bool stopDaemon) {
    if (shuttingDown_) return;
    shuttingDown_ = true;
    quitting_ = true;
    persistUiState();

    auto finish = [this]() {
        if (tray_) tray_->hide();
        QCoreApplication::quit();
    };

    if (!stopDaemon || !client_->isReady()) {
        finish();
        return;
    }

    QJsonObject req;
    req.insert(QStringLiteral("type"), QStringLiteral("shutdown"));
    client_->sendRequest(req, [finish](bool, const QJsonObject&, const QString&) {
        finish();
    });
    // Fallback if the pipe drops before the shutdown reply arrives.
    QTimer::singleShot(800, this, finish);
}

void MainWindow::syncTraySpeedChecks(quint64 currentBps) {
    if (!trayLimitOff_) return;
    bool matched = false;
    for (QAction* act : trayLimitPresets_) {
        const quint64 v = act->data().toULongLong();
        const bool isMatch = (currentBps > 0 && v == currentBps);
        act->setChecked(isMatch);
        if (isMatch) matched = true;
    }
    trayLimitOff_->setChecked(currentBps == 0 || !matched);
}

void MainWindow::setupTray() {
    tray_ = new QSystemTrayIcon(QIcon(QStringLiteral(":/icons/seaway.svg")), this);
    auto* menu = new QMenu(this);
    const auto& loc = LocaleManager::instance();

    trayShow_ = menu->addAction(loc.t(QStringLiteral("tray.show")));
    QFont boldFont = trayShow_->font();
    boldFont.setBold(true);
    trayShow_->setFont(boldFont);
    trayAddUrl_ = menu->addAction(loc.t(QStringLiteral("tray.add_url")));
    menu->addSeparator();
    trayPauseAll_ = menu->addAction(loc.t(QStringLiteral("tray.pause_all")));
    trayResumeAll_ = menu->addAction(loc.t(QStringLiteral("tray.resume_all")));

    traySpeedMenu_ = menu->addMenu(loc.t(QStringLiteral("tray.speed_limit")));
    auto* group = new QActionGroup(traySpeedMenu_);
    group->setExclusive(true);

    trayLimitOff_ = traySpeedMenu_->addAction(loc.t(QStringLiteral("tray.limit_off")));
    trayLimitOff_->setCheckable(true);
    trayLimitOff_->setData(static_cast<qulonglong>(0));
    trayLimitOff_->setChecked(true);
    group->addAction(trayLimitOff_);
    traySpeedMenu_->addSeparator();

    const QVector<QPair<QString, qulonglong>> presets = {
        {QStringLiteral("500 KB/s"), 500ULL * 1024ULL},
        {QStringLiteral("1 MB/s"), 1024ULL * 1024ULL},
        {QStringLiteral("2 MB/s"), 2ULL * 1024ULL * 1024ULL},
        {QStringLiteral("5 MB/s"), 5ULL * 1024ULL * 1024ULL},
        {QStringLiteral("10 MB/s"), 10ULL * 1024ULL * 1024ULL},
    };
    trayLimitPresets_.clear();
    for (const auto& p : presets) {
        QAction* act = traySpeedMenu_->addAction(p.first);
        act->setCheckable(true);
        act->setData(p.second);
        group->addAction(act);
        trayLimitPresets_.append(act);
    }
    connect(group, &QActionGroup::triggered, this, [this](QAction* act) {
        const qulonglong bps = act->data().toULongLong();
        QJsonObject req;
        req.insert(QStringLiteral("type"), QStringLiteral("set_global_speed_limit"));
        req.insert(QStringLiteral("bytes_per_sec"),
                   bps == 0 ? QJsonValue::Null : QJsonValue(static_cast<qint64>(bps)));
        client_->sendRequest(req);
    });

    menu->addSeparator();
    trayExit_ = menu->addAction(loc.t(QStringLiteral("tray.exit")));
    trayExitAll_ = menu->addAction(loc.t(QStringLiteral("tray.exit_all")));

    connect(trayShow_, &QAction::triggered, this, [this]() {
        showNormal();
        raise();
        activateWindow();
    });
    connect(trayAddUrl_, &QAction::triggered, this, &MainWindow::onAddUrl);
    connect(trayPauseAll_, &QAction::triggered, this, &MainWindow::onStopAll);
    connect(trayResumeAll_, &QAction::triggered, this, [this]() {
        QJsonObject req;
        req.insert(QStringLiteral("type"), QStringLiteral("resume_all"));
        client_->sendRequest(req);
    });
    connect(trayExit_, &QAction::triggered, this, [this]() { quitApp(false); });
    connect(trayExitAll_, &QAction::triggered, this, [this]() { quitApp(true); });
    connect(tray_, &QSystemTrayIcon::activated, this, [this](QSystemTrayIcon::ActivationReason reason) {
        if (reason == QSystemTrayIcon::DoubleClick || reason == QSystemTrayIcon::Trigger) {
            showNormal();
            raise();
            activateWindow();
        }
    });

    tray_->setContextMenu(menu);
    tray_->show();
}

void MainWindow::closeEvent(QCloseEvent* event) {
    persistUiState();
    const bool closeToTray = settings_.value(QStringLiteral("close_to_tray")).toBool(true);
    if (!quitting_ && closeToTray && tray_ && tray_->isVisible()) {
        hide();
        event->ignore();
        return;
    }
    event->accept();
}

void MainWindow::retranslateUi() {
    const auto& loc = LocaleManager::instance();
    setWindowTitle(loc.t(QStringLiteral("app.title")));
    if (tray_) {
        tray_->setToolTip(loc.t(QStringLiteral("app.title")));
    }

    menuTasks_->setTitle(loc.t(QStringLiteral("menu.tasks")));
    menuView_->setTitle(loc.t(QStringLiteral("menu.view")));
    menuHelp_->setTitle(loc.t(QStringLiteral("menu.help")));

    actAdd_->setText(loc.t(QStringLiteral("toolbar.add_url")));
    actResume_->setText(loc.t(QStringLiteral("toolbar.resume")));
    actStop_->setText(loc.t(QStringLiteral("toolbar.stop")));
    actStopAll_->setText(loc.t(QStringLiteral("toolbar.stop_all")));
    actDelete_->setText(loc.t(QStringLiteral("toolbar.delete")));
    actDeleteDone_->setText(loc.t(QStringLiteral("toolbar.delete_completed")));
    actOptions_->setText(loc.t(QStringLiteral("toolbar.options")));
    actStartQueue_->setText(loc.t(QStringLiteral("toolbar.start_queue")));
    actStopQueue_->setText(loc.t(QStringLiteral("toolbar.stop_queue")));
    actBatch_->setText(loc.t(QStringLiteral("toolbar.batch")));
    actScheduler_->setText(loc.t(QStringLiteral("toolbar.scheduler")));
    actMedia_->setText(loc.t(QStringLiteral("toolbar.media")));
    actTheme_->setText(loc.t(QStringLiteral("menu.theme")));
    actAbout_->setText(loc.t(QStringLiteral("menu.about")));

    if (trayShow_) {
        trayShow_->setText(loc.t(QStringLiteral("tray.show")));
        trayAddUrl_->setText(loc.t(QStringLiteral("tray.add_url")));
        trayPauseAll_->setText(loc.t(QStringLiteral("tray.pause_all")));
        trayResumeAll_->setText(loc.t(QStringLiteral("tray.resume_all")));
        traySpeedMenu_->setTitle(loc.t(QStringLiteral("tray.speed_limit")));
        trayLimitOff_->setText(loc.t(QStringLiteral("tray.limit_off")));
        trayExit_->setText(loc.t(QStringLiteral("tray.exit")));
        trayExitAll_->setText(loc.t(QStringLiteral("tray.exit_all")));
    }

    populateTree();
    stDaemon_->setText(loc.t(client_->isReady() ? QStringLiteral("status.connected")
                                                : QStringLiteral("status.disconnected")));
    if (searchEdit_) {
        searchEdit_->setPlaceholderText(loc.t(QStringLiteral("search.placeholder")));
        searchEdit_->setToolTip(loc.t(QStringLiteral("search.clear")));
    }
}

void MainWindow::persistUiState() {
    // Window state lives in QSettings (org/app scoped), NOT in the daemon-synced
    // settings_ JSON: geometry must survive daemon settings overwrites.
    QSettings ui;
    ui.setValue(QStringLiteral("main_window/geometry"), saveGeometry());
    ui.setValue(QStringLiteral("main_window/state"), saveState());
    if (splitter_) {
        const QList<int> sizes = splitter_->sizes();
        QVariantList out;
        out.reserve(sizes.size());
        for (int v : sizes) {
            out.append(v);
        }
        ui.setValue(QStringLiteral("main_window/splitter_sizes"), out);
    }
}

void MainWindow::restoreUiState() {
    QSettings ui;
    const QByteArray geometry = ui.value(QStringLiteral("main_window/geometry")).toByteArray();
    if (!geometry.isEmpty()) {
        restoreGeometry(geometry);
    }
    const QByteArray state = ui.value(QStringLiteral("main_window/state")).toByteArray();
    if (!state.isEmpty()) {
        restoreState(state);
    }
}

void MainWindow::restoreSplitterSizes() {
    QSettings ui;
    const QVariantList sizes =
        ui.value(QStringLiteral("main_window/splitter_sizes")).toList();
    if (!sizes.isEmpty()) {
        QList<int> restored;
        restored.reserve(sizes.size());
        for (const QVariant& v : sizes) {
            restored.append(v.toInt());
        }
        splitter_->setSizes(restored);
    } else {
        splitter_->setSizes({205, 775});
    }
}

void MainWindow::populateTree() {
    const auto& loc = LocaleManager::instance();
    tree_->clear();

    auto* allItem = new QTreeWidgetItem(tree_, {loc.t(QStringLiteral("tree.all"))});
    allItem->setData(0, Qt::UserRole, QStringLiteral("all:"));
    allItem->setExpanded(true);

    const QVector<QPair<QString, QString>> cats = {
        {QStringLiteral("cat_compressed"), loc.t(QStringLiteral("category.compressed"))},
        {QStringLiteral("cat_documents"),  loc.t(QStringLiteral("category.documents"))},
        {QStringLiteral("cat_music"),      loc.t(QStringLiteral("category.music"))},
        {QStringLiteral("cat_programs"),   loc.t(QStringLiteral("category.programs"))},
        {QStringLiteral("cat_video"),      loc.t(QStringLiteral("category.video"))},
        {QStringLiteral("cat_images"),     loc.t(QStringLiteral("category.images"))},
    };
    for (const auto& c : cats) {
        auto* ci = new QTreeWidgetItem(allItem, {c.second});
        ci->setData(0, Qt::UserRole, QStringLiteral("cat:%1").arg(c.first));
    }

    auto* unfin = new QTreeWidgetItem(tree_, {loc.t(QStringLiteral("tree.unfinished"))});
    unfin->setData(0, Qt::UserRole, QStringLiteral("unfinished:"));

    auto* fin = new QTreeWidgetItem(tree_, {loc.t(QStringLiteral("tree.finished"))});
    fin->setData(0, Qt::UserRole, QStringLiteral("finished:"));

    auto* queues = new QTreeWidgetItem(tree_, {loc.t(QStringLiteral("tree.queues"))});
    queues->setExpanded(true);
    auto* mainQ = new QTreeWidgetItem(queues, {loc.t(QStringLiteral("queue.main"))});
    mainQ->setData(0, Qt::UserRole, QStringLiteral("queue:q_main"));

    tree_->setCurrentItem(allItem);
}

void MainWindow::applyTheme(const QString& themeName) {
    currentTheme_ = (themeName == QStringLiteral("classic_dark"))
                        ? QStringLiteral("classic_dark")
                        : QStringLiteral("classic_light");
    QFile f(QStringLiteral(":/themes/%1.qss").arg(currentTheme_));
    if (f.open(QIODevice::ReadOnly)) {
        qApp->setStyleSheet(QString::fromUtf8(f.readAll()));
    }
}

void MainWindow::applyLanguage(const QString& langCode) {
    LocaleManager::instance().load(langCode);
}

void MainWindow::onConnectionChanged(bool connected) {
    const auto& loc = LocaleManager::instance();
    stDaemon_->setText(loc.t(connected ? QStringLiteral("status.connected")
                                       : QStringLiteral("status.disconnected")));
    if (connected) refreshFromDaemon();
}

void MainWindow::refreshFromDaemon() {
    QJsonObject reqSettings;
    reqSettings.insert(QStringLiteral("type"), QStringLiteral("get_settings"));
    client_->sendRequest(reqSettings, [this](bool ok, const QJsonObject& payload, const QString&) {
        if (!ok) return;
        settings_ = payload.value(QStringLiteral("settings")).toObject();
        applyTheme(settings_.value(QStringLiteral("theme")).toString(QStringLiteral("classic_light")));
        const QString lang = settings_.value(QStringLiteral("locale")).toString(QStringLiteral("en"));
        if (lang != LocaleManager::instance().language()) applyLanguage(lang);
    });

    QJsonObject reqJobs;
    reqJobs.insert(QStringLiteral("type"), QStringLiteral("list_jobs"));
    reqJobs.insert(QStringLiteral("limit"), 1000);
    client_->sendRequest(reqJobs, [this](bool ok, const QJsonObject& payload, const QString&) {
        if (!ok) return;
        const QJsonArray arr = payload.value(QStringLiteral("items")).toArray();
        QVector<JobSummary> list;
        list.reserve(arr.size());
        for (const auto& v : arr) list.append(JobSummary::fromJson(v.toObject()));
        model_->setJobs(std::move(list));
    });
}

void MainWindow::onEventReceived(const QJsonObject& ev) {
    const auto& loc = LocaleManager::instance();
    const QString kind = ev.value(QStringLiteral("event")).toString();

    if (kind == QStringLiteral("progress_batch")) {
        const QJsonArray jobs = ev.value(QStringLiteral("jobs")).toArray();
        model_->applyProgressBatch(jobs);

        for (auto it = progressDialogs_.begin(); it != progressDialogs_.end();) {
            if (!it.value()) {
                it = progressDialogs_.erase(it);
                continue;
            }
            if (auto j = model_->jobById(it.key())) it.value()->updateJob(*j);
            ++it;
        }

        stSummary_->setText(loc.tFormat(QStringLiteral("status.summary"), {
            {QStringLiteral("active"), QString::number(ev.value(QStringLiteral("active_count")).toInt(0))},
            {QStringLiteral("queued"), QString::number(ev.value(QStringLiteral("queued_count")).toInt(0))},
        }));
        const quint64 speed = static_cast<quint64>(ev.value(QStringLiteral("total_speed_bps")).toDouble(0));
        stSpeed_->setText(loc.tFormat(QStringLiteral("status.speed"), {
            {QStringLiteral("speed"), formatSpeed(speed)},
        }));
        if (ev.value(QStringLiteral("global_speed_limit_bps")).isNull()) {
            stLimit_->setText(loc.t(QStringLiteral("status.limit_off")));
        } else {
            const quint64 lim = static_cast<quint64>(ev.value(QStringLiteral("global_speed_limit_bps")).toDouble(0));
            stLimit_->setText(loc.tFormat(QStringLiteral("status.limit_on"), {
                {QStringLiteral("limit"), formatSpeed(lim)},
            }));
        }
        syncTraySpeedChecks(ev.value(QStringLiteral("global_speed_limit_bps")).isNull()
                                ? 0ULL
                                : static_cast<quint64>(ev.value(QStringLiteral("global_speed_limit_bps")).toInteger(0)));
        if (!ev.value(QStringLiteral("free_disk_bytes")).isNull()) {
            const quint64 free = static_cast<quint64>(ev.value(QStringLiteral("free_disk_bytes")).toDouble(0));
            stDisk_->setText(loc.tFormat(QStringLiteral("status.disk_free"), {
                {QStringLiteral("free"), formatBytes(free)},
            }));
        }
    } else if (kind == QStringLiteral("job_added") || kind == QStringLiteral("job_updated")) {
        const auto j = JobSummary::fromJson(ev.value(QStringLiteral("job")).toObject());
        model_->upsertJob(j);
        if (auto dlg = progressDialogs_.value(j.id)) dlg->updateJob(j);
    } else if (kind == QStringLiteral("job_removed")) {
        const QString id = ev.value(QStringLiteral("job_id")).toString();
        model_->removeJob(id);
        if (auto dlg = progressDialogs_.take(id)) dlg->close();
    } else if (kind == QStringLiteral("needs_browser_auth")) {
        const QString url = ev.value(QStringLiteral("url")).toString();
        QMessageBox box(this);
        box.setIcon(QMessageBox::Warning);
        box.setWindowTitle(loc.t(QStringLiteral("dialog.auth.title")));
        box.setText(loc.t(QStringLiteral("dialog.auth.body")));
        box.setInformativeText(bidiIsolate(url));
        auto* openBtn = box.addButton(loc.t(QStringLiteral("dialog.auth.open_browser")), QMessageBox::AcceptRole);
        box.addButton(QMessageBox::Close);
        box.exec();
        if (box.clickedButton() == openBtn) QDesktopServices::openUrl(QUrl(url));
    }
}

void MainWindow::onAddUrl() {
    const QString defDir = settings_.value(QStringLiteral("default_save_dir")).toString();
    const int defConns = settings_.value(QStringLiteral("default_connections_per_job")).toInt(8);
    AddUrlDialog dlg(defDir, defConns, this);
    if (dlg.exec() != QDialog::Accepted || dlg.url().isEmpty()) return;

    QJsonObject req;
    req.insert(QStringLiteral("type"), QStringLiteral("add_job"));
    req.insert(QStringLiteral("url"), dlg.url());
    if (!dlg.filename().isEmpty()) req.insert(QStringLiteral("filename"), dlg.filename());
    if (!dlg.saveDir().isEmpty()) req.insert(QStringLiteral("save_dir"), dlg.saveDir());
    req.insert(QStringLiteral("max_connections"), dlg.connections());
    req.insert(QStringLiteral("start_immediately"), dlg.startImmediately());
    client_->sendRequest(req);
}

void MainWindow::onBatchGrab() {
    const QString defDir = settings_.value(QStringLiteral("default_save_dir")).toString();
    const int defConns = settings_.value(QStringLiteral("default_connections_per_job")).toInt(8);
    BatchGrabberDialog dlg(defDir, defConns, this);
    if (dlg.exec() != QDialog::Accepted) return;
    const QStringList urls = dlg.selectedUrls();
    if (urls.isEmpty()) return;
    for (const QString& u : urls) {
        QJsonObject req;
        req.insert(QStringLiteral("type"), QStringLiteral("add_job"));
        req.insert(QStringLiteral("url"), u);
        if (!dlg.saveDir().isEmpty()) req.insert(QStringLiteral("save_dir"), dlg.saveDir());
        req.insert(QStringLiteral("max_connections"), dlg.connections());
        req.insert(QStringLiteral("start_immediately"), dlg.startImmediately());
        client_->sendRequest(req);
    }
}

void MainWindow::onScheduler() {
    auto* dlg = new SchedulerDialog(client_, this);
    dlg->show();
}

void MainWindow::onMediaGrab() {
    const QString defDir = settings_.value(QStringLiteral("default_save_dir")).toString();
    auto* dlg = new MediaGrabDialog(client_, defDir, this);
    dlg->show();
}

QString MainWindow::selectedJobId() const {
    const auto idx = table_->currentIndex();
    if (!idx.isValid()) return {};
    return idx.data(JobTableModel::JobIdRole).toString();
}

void MainWindow::onResumeSelected() {
    const QString id = selectedJobId();
    if (id.isEmpty()) return;
    QJsonObject req;
    req.insert(QStringLiteral("type"), QStringLiteral("resume_job"));
    req.insert(QStringLiteral("job_id"), id);
    client_->sendRequest(req);
}

void MainWindow::onStopSelected() {
    const QString id = selectedJobId();
    if (id.isEmpty()) return;
    QJsonObject req;
    req.insert(QStringLiteral("type"), QStringLiteral("pause_job"));
    req.insert(QStringLiteral("job_id"), id);
    client_->sendRequest(req);
}

void MainWindow::onStopAll() {
    QJsonObject req;
    req.insert(QStringLiteral("type"), QStringLiteral("pause_all"));
    client_->sendRequest(req);
}

void MainWindow::onDeleteSelected() {
    const QString id = selectedJobId();
    if (id.isEmpty()) return;
    const auto& loc = LocaleManager::instance();
    QMessageBox box(this);
    box.setWindowTitle(loc.t(QStringLiteral("dialog.delete.title")));
    box.setText(loc.t(QStringLiteral("dialog.delete.prompt")));
    auto* chk = new QCheckBox(loc.t(QStringLiteral("dialog.delete.also_files")), &box);
    box.setCheckBox(chk);
    box.setStandardButtons(QMessageBox::Yes | QMessageBox::No);
    if (box.exec() != QMessageBox::Yes) return;

    QJsonObject req;
    req.insert(QStringLiteral("type"), QStringLiteral("delete_job"));
    req.insert(QStringLiteral("job_id"), id);
    req.insert(QStringLiteral("mode"), chk->isChecked() ? QStringLiteral("with_files") : QStringLiteral("list_only"));
    client_->sendRequest(req);
}

void MainWindow::onDeleteCompleted() {
    QJsonObject req;
    req.insert(QStringLiteral("type"), QStringLiteral("delete_completed"));
    req.insert(QStringLiteral("mode"), QStringLiteral("list_only"));
    client_->sendRequest(req);
}

void MainWindow::onOpenOptions() {
    OptionsDialog dlg(settings_, client_, this);
    if (dlg.exec() != QDialog::Accepted) return;
    const QJsonObject updated = dlg.updatedSettings();
    QJsonObject req;
    req.insert(QStringLiteral("type"), QStringLiteral("update_settings"));
    req.insert(QStringLiteral("settings"), updated);
    client_->sendRequest(req, [this, updated](bool ok, const QJsonObject&, const QString&) {
        if (!ok) return;
        settings_ = updated;
        applyTheme(updated.value(QStringLiteral("theme")).toString(QStringLiteral("classic_light")));
        applyLanguage(updated.value(QStringLiteral("locale")).toString(QStringLiteral("en")));
    });
}

void MainWindow::onToggleQueue(bool start) {
    QJsonObject req;
    req.insert(QStringLiteral("type"), start ? QStringLiteral("start_queue") : QStringLiteral("stop_queue"));
    req.insert(QStringLiteral("queue_id"), QStringLiteral("q_main"));
    client_->sendRequest(req);
}

void MainWindow::onTreeSelectionChanged() {
    auto* item = tree_->currentItem();
    if (!item) return;
    const QString tag = item->data(0, Qt::UserRole).toString();
    if (tag.isEmpty()) return;

    const int sep = tag.indexOf(QLatin1Char(':'));
    const QString kind = tag.left(sep);
    const QString val = tag.mid(sep + 1);
    if (kind == QStringLiteral("all")) proxy_->setScope(JobFilterProxy::Scope::All);
    else if (kind == QStringLiteral("unfinished")) proxy_->setScope(JobFilterProxy::Scope::Unfinished);
    else if (kind == QStringLiteral("finished")) proxy_->setScope(JobFilterProxy::Scope::Finished);
    else if (kind == QStringLiteral("cat")) proxy_->setScope(JobFilterProxy::Scope::Category, val);
    else if (kind == QStringLiteral("queue")) proxy_->setScope(JobFilterProxy::Scope::Queue, val);
}

void MainWindow::openProgressDialog(const QString& jobId) {
    if (auto existing = progressDialogs_.value(jobId)) {
        existing->raise();
        existing->activateWindow();
        return;
    }
    const auto job = model_->jobById(jobId);
    if (!job.has_value()) return;
    auto* dlg = new ProgressDialog(*job, this);
    connect(dlg, &ProgressDialog::pauseRequested, this, [this](const QString& id) {
        QJsonObject req;
        req.insert(QStringLiteral("type"), QStringLiteral("pause_job"));
        req.insert(QStringLiteral("job_id"), id);
        client_->sendRequest(req);
    });
    connect(dlg, &ProgressDialog::resumeRequested, this, [this](const QString& id) {
        QJsonObject req;
        req.insert(QStringLiteral("type"), QStringLiteral("resume_job"));
        req.insert(QStringLiteral("job_id"), id);
        client_->sendRequest(req);
    });
    progressDialogs_.insert(jobId, dlg);
    dlg->show();
}

void MainWindow::onTableDoubleClicked(const QModelIndex& proxyIdx) {
    if (!proxyIdx.isValid()) return;
    const QString id = proxyIdx.data(JobTableModel::JobIdRole).toString();
    const auto job = model_->jobById(id);
    if (!job.has_value()) return;
    if (job->state == QStringLiteral("completed")) {
        QDesktopServices::openUrl(QUrl::fromLocalFile(QDir(job->saveDir).filePath(job->filename)));
    } else {
        openProgressDialog(id);
    }
}

void MainWindow::onTableContextMenu(const QPoint& pos) {
    const auto idx = table_->indexAt(pos);
    if (!idx.isValid()) return;
    table_->selectRow(idx.row());
    const QString id = idx.data(JobTableModel::JobIdRole).toString();
    const auto job = model_->jobById(id);
    if (!job.has_value()) return;

    const auto& loc = LocaleManager::instance();
    QMenu menu(this);
    auto* aOpen = menu.addAction(loc.t(QStringLiteral("ctx.open_file")));
    auto* aFolder = menu.addAction(loc.t(QStringLiteral("ctx.open_folder")));
    menu.addSeparator();
    auto* aResume = menu.addAction(loc.t(QStringLiteral("ctx.resume")));
    auto* aStop = menu.addAction(loc.t(QStringLiteral("ctx.stop")));
    auto* aDetails = menu.addAction(loc.t(QStringLiteral("ctx.details")));
    menu.addSeparator();
    auto* aCopy = menu.addAction(loc.t(QStringLiteral("ctx.copy_url")));
    auto* aDel = menu.addAction(loc.t(QStringLiteral("ctx.delete")));

    QAction* picked = menu.exec(table_->viewport()->mapToGlobal(pos));
    if (picked == aOpen) {
        QDesktopServices::openUrl(QUrl::fromLocalFile(QDir(job->saveDir).filePath(job->filename)));
    } else if (picked == aFolder) {
        QDesktopServices::openUrl(QUrl::fromLocalFile(job->saveDir));
    } else if (picked == aResume) {
        onResumeSelected();
    } else if (picked == aStop) {
        onStopSelected();
    } else if (picked == aDetails) {
        openProgressDialog(id);
    } else if (picked == aCopy) {
        QGuiApplication::clipboard()->setText(job->url);
    } else if (picked == aDel) {
        onDeleteSelected();
    }
}
