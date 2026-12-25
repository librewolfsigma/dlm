cmake_minimum_required(VERSION 3.22)
project(dlm-ui-qt VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_AUTOMOC ON)
set(CMAKE_AUTORCC ON)

find_package(Qt6 REQUIRED COMPONENTS Core Widgets Network Svg)

qt_add_executable(dlm-ui-qt
    resources/app.qrc
    src/main.cpp
    src/i18n/LocaleManager.h
    src/i18n/LocaleManager.cpp
    src/ipc/ProtocolTypes.h
    src/ipc/DaemonClient.h
    src/ipc/DaemonClient.cpp
    src/models/JobTableModel.h
    src/models/JobTableModel.cpp
    src/delegates/BidiTextDelegate.h
    src/delegates/BidiTextDelegate.cpp
    src/delegates/ProgressDelegate.h
    src/delegates/ProgressDelegate.cpp
    src/widgets/SegmentBarWidget.h
    src/widgets/SegmentBarWidget.cpp
    src/widgets/MainWindow.h
    src/widgets/MainWindow.cpp
    src/dialogs/AddUrlDialog.h
    src/dialogs/AddUrlDialog.cpp
    src/dialogs/BatchGrabberDialog.h
    src/dialogs/BatchGrabberDialog.cpp
    src/dialogs/SchedulerDialog.h
    src/dialogs/SchedulerDialog.cpp
    src/dialogs/MediaGrabDialog.h
    src/dialogs/MediaGrabDialog.cpp
    src/dialogs/ProgressDialog.h
    src/dialogs/ProgressDialog.cpp
    src/dialogs/OptionsDialog.h
    src/dialogs/OptionsDialog.cpp
)

target_include_directories(dlm-ui-qt PRIVATE src)
target_link_libraries(dlm-ui-qt PRIVATE
    Qt6::Core
    Qt6::Widgets
    Qt6::Network
    Qt6::Svg
)

set_target_properties(dlm-ui-qt PROPERTIES WIN32_EXECUTABLE TRUE MACOSX_BUNDLE TRUE)

# Windows: embed the app icon resource (.rc -> seaway.ico) and link shell32
# for SetCurrentProcessExplicitAppUserModelID in main.cpp.
if(WIN32)
    target_sources(dlm-ui-qt PRIVATE resources/seaway.rc)
    target_link_libraries(dlm-ui-qt PRIVATE shell32)
endif()
