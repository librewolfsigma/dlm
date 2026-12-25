#pragma once

#include <QHash>
#include <QObject>
#include <QString>

class LocaleManager : public QObject {
    Q_OBJECT
public:
    static LocaleManager& instance();

    bool load(const QString& langCode);
    QString language() const { return lang_; }
    bool isRtl() const { return isRtl_; }
    QString t(const QString& key) const;
    QString tFormat(const QString& key, const QHash<QString, QString>& vars) const;

signals:
    void languageChanged(const QString& langCode, bool isRtl);

private:
    explicit LocaleManager(QObject* parent = nullptr);
    QString lang_ = QStringLiteral("en");
    bool isRtl_ = false;
    QHash<QString, QString> strings_;
};
