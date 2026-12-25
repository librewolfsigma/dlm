#include "LocaleManager.h"

#include <QFile>
#include <QJsonDocument>
#include <QJsonObject>

LocaleManager& LocaleManager::instance() {
    static LocaleManager mgr;
    return mgr;
}

LocaleManager::LocaleManager(QObject* parent) : QObject(parent) {
    load(QStringLiteral("en"));
}

bool LocaleManager::load(const QString& langCode) {
    const QString code = (langCode == QStringLiteral("fa")) ? QStringLiteral("fa")
                                                             : QStringLiteral("en");
    QFile f(QStringLiteral(":/locales/%1.json").arg(code));
    if (!f.open(QIODevice::ReadOnly)) return false;

    const auto doc = QJsonDocument::fromJson(f.readAll());
    if (!doc.isObject()) return false;

    const auto obj = doc.object();
    QHash<QString, QString> map;
    map.reserve(obj.size());
    for (auto it = obj.begin(); it != obj.end(); ++it) {
        if (it.value().isString()) map.insert(it.key(), it.value().toString());
    }
    strings_ = std::move(map);
    lang_ = code;
    isRtl_ = (strings_.value(QStringLiteral("_meta.dir")) == QStringLiteral("rtl"));
    emit languageChanged(lang_, isRtl_);
    return true;
}

QString LocaleManager::t(const QString& key) const {
    return strings_.value(key, key);
}

QString LocaleManager::tFormat(const QString& key, const QHash<QString, QString>& vars) const {
    QString out = t(key);
    for (auto it = vars.begin(); it != vars.end(); ++it) {
        out.replace(QStringLiteral("{%1}").arg(it.key()), it.value());
    }
    return out;
}
