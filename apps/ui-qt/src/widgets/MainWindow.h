#pragma once

#include "dialogs/ProgressDialog.h"
#include "ipc/DaemonClient.h"
#include "models/JobTableModel.h"

#include <QHash>
#include <QJsonObject>
#include <QLabel>
#include <QLineEdit>
#include <QMainWindow>
#include <QPointer>
#include <QSystemTrayIcon>
#include <QTableView>
#include <QTimer>
#include <QToolBar>
#include <QTreeWidget>
#include <QVector>

class QSplitter;

class MainWindow : public QMainWindow {
    Q_OBJECT
public:
    explicit MainWindow(DaemonClient* client, QWidget* parent = nullptr);

protected:
    void closeEvent(QCloseEvent* event) override;

private slots:
    void onConnectionChanged(bool connected);
    void onEventReceived(const QJsonObject& eventObj);
    void onAddUrl();
    void onBatchGrab();
    void onScheduler();
    void onMediaGrab();
    void onResumeSelected();
    void onStopSelected();
    void onStopAll();
    void onDeleteSelected();
    void onDeleteCompleted();
    void onOpenOptions();
    void onToggleQueue(bool start);
    void onTreeSelectionChanged();
    void onTableContextMenu(const QPoint& pos);
    void onTableDoubleClicked(const QModelIndex& proxyIdx);
    void applyTheme(const QString& themeName);
    void applyLanguage(const QString& langCode);

private:
    void buildUi();
    void retranslateUi();
    void populateTree();
    void refreshFromDaemon();
    void openProgressDialog(const QString& jobId);
    QString selectedJobId() const;
    void setupTray();
    void quitApp(bool stopDaemon);
    void syncTraySpeedChecks(quint64 currentBps);
    void persistUiState();
    void restoreUiState();
    void restoreSplitterSizes();

    DaemonClient* client_ = nullptr;
    JobTableModel* model_ = nullptr;
    JobFilterProxy* proxy_ = nullptr;
    QTreeWidget* tree_ = nullptr;
    QTableView* table_ = nullptr;
    QToolBar* toolbar_ = nullptr;
    QSystemTrayIcon* tray_ = nullptr;
    QSplitter* splitter_ = nullptr;
    QLineEdit* searchEdit_ = nullptr;
    QTimer* searchTimer_ = nullptr;

    QLabel* stSummary_ = nullptr;
    QLabel* stSpeed_ = nullptr;
    QLabel* stLimit_ = nullptr;
    QLabel* stDisk_ = nullptr;
    QLabel* stDaemon_ = nullptr;

    QAction* actAdd_ = nullptr;
    QAction* actResume_ = nullptr;
    QAction* actStop_ = nullptr;
    QAction* actStopAll_ = nullptr;
    QAction* actDelete_ = nullptr;
    QAction* actDeleteDone_ = nullptr;
    QAction* actOptions_ = nullptr;
    QAction* actStartQueue_ = nullptr;
    QAction* actStopQueue_ = nullptr;
    QAction* actBatch_ = nullptr;
    QAction* actScheduler_ = nullptr;
    QAction* actMedia_ = nullptr;
    QAction* actTheme_ = nullptr;
    QAction* actAbout_ = nullptr;
    QAction* trayShow_ = nullptr;
    QAction* trayPauseAll_ = nullptr;
    QAction* trayExit_ = nullptr;
    QAction* trayExitAll_ = nullptr;
    QAction* trayAddUrl_ = nullptr;
    QAction* trayResumeAll_ = nullptr;
    QMenu* traySpeedMenu_ = nullptr;
    QAction* trayLimitOff_ = nullptr;
    QVector<QAction*> trayLimitPresets_;

    QMenu* menuTasks_ = nullptr;
    QMenu* menuView_ = nullptr;
    QMenu* menuHelp_ = nullptr;

    QJsonObject settings_;
    QString currentTheme_ = QStringLiteral("classic_light");
    bool quitting_ = false;
    bool shuttingDown_ = false;
    QHash<QString, QPointer<ProgressDialog>> progressDialogs_;
};
