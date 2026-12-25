#pragma once

#include "ipc/DaemonClient.h"

#include <QCheckBox>
#include <QComboBox>
#include <QDialog>
#include <QJsonObject>
#include <QLineEdit>
#include <QSpinBox>

class QTabWidget;
class QTableWidget;
class QListWidget;
class QLabel;

class OptionsDialog : public QDialog {
    Q_OBJECT
public:
    OptionsDialog(const QJsonObject& currentSettings, DaemonClient* client, QWidget* parent = nullptr);
    QJsonObject updatedSettings() const;

private:
    void loadHostRules();
    void loadCategories();

    QJsonObject base_;
    DaemonClient* client_ = nullptr;
    QTabWidget* tabs_ = nullptr;

    // General tab
    QLineEdit* saveDirEdit_ = nullptr;
    QComboBox* langCombo_ = nullptr;
    QComboBox* themeCombo_ = nullptr;
    QCheckBox* closeToTrayChk_ = nullptr;
    QCheckBox* startMinimizedChk_ = nullptr;

    // Connection tab
    QSpinBox* connsSpin_ = nullptr;
    QSpinBox* maxJobsSpin_ = nullptr;
    QSpinBox* limitKbSpin_ = nullptr;
    QCheckBox* http1Chk_ = nullptr;
    QLineEdit* uaEdit_ = nullptr;
    QSpinBox* minDiskMbSpin_ = nullptr;

    // Proxy tab (Wave 1: HTTP/HTTPS/SOCKS5(h) settings)
    QComboBox* proxyModeCombo_ = nullptr;
    QLineEdit* proxyHostEdit_ = nullptr;
    QSpinBox* proxyPortSpin_ = nullptr;
    QLineEdit* proxyUserEdit_ = nullptr;
    QLineEdit* proxyPassEdit_ = nullptr;
    QLineEdit* proxyBypassEdit_ = nullptr;
    QCheckBox* proxyRemoteDnsChk_ = nullptr;

    // Host Rules / Categories tabs (read-only views)
    QTableWidget* hostsTable_ = nullptr;
    QListWidget* categoriesList_ = nullptr;
    QLabel* hostsHint_ = nullptr;
    QLabel* categoriesHint_ = nullptr;
};
