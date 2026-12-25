#include "i18n/LocaleManager.h"
#include "ipc/DaemonClient.h"
#include "widgets/MainWindow.h"

#include <QApplication>

int main(int argc, char* argv[]) {
    QApplication app(argc, argv);
    app.setApplicationName(QStringLiteral("DLM"));
    app.setApplicationVersion(QStringLiteral("0.1.0"));
    app.setQuitOnLastWindowClosed(false); // keep tray alive when window hides

    LocaleManager::instance().load(QStringLiteral("en"));

    DaemonClient client;
    MainWindow win(&client);
    win.show();
    client.start();

    return app.exec();
}
