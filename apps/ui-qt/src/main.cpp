#include "i18n/LocaleManager.h"
#include "ipc/DaemonClient.h"
#include "widgets/MainWindow.h"

#include <QApplication>
#include <QIcon>

#ifdef Q_OS_WIN
#include <shobjidl.h>
#endif

int main(int argc, char* argv[]) {
#ifdef Q_OS_WIN
    // Explicit AppUserModelID BEFORE QApplication: required for correct
    // taskbar grouping/pinning and shortcut identity on Windows 10/11.
    SetCurrentProcessExplicitAppUserModelID(L"Seaway.DownloadManager.App");
#endif
    QApplication app(argc, argv);
    QCoreApplication::setOrganizationName(QStringLiteral("Seaway"));
    app.setApplicationName(QStringLiteral("Seaway"));
    app.setApplicationVersion(QStringLiteral("0.1.0"));
    app.setWindowIcon(QIcon(QStringLiteral(":/icons/seaway.svg")));
    app.setQuitOnLastWindowClosed(false); // keep tray alive when window hides

    LocaleManager::instance().load(QStringLiteral("en"));

    DaemonClient client;
    MainWindow win(&client);
    win.show();
    client.start();

    return app.exec();
}
