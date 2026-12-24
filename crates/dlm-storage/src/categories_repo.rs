//! File-extension -> category matching.

use crate::db::{Storage, StorageError};
use dlm_proto::CategoryId;

#[derive(Debug, Clone)]
pub struct CategoryRow {
    pub id: CategoryId,
    pub name_key: String,
    pub extensions: Vec<String>,
    pub default_dir: String,
}

impl Storage {
    pub fn list_categories(&self) -> Result<Vec<CategoryRow>, StorageError> {
        let mut stmt = self.conn().prepare(
            "SELECT id, name_key, extensions, default_dir FROM categories ORDER BY sort_order ASC",
        )?;
        let mut rows = Vec::new();
        let mut query = stmt.query([])?;
        while let Some(r) = query.next()? {
            let id_s: String = r.get(0)?;
            let Ok(id) = CategoryId::new(id_s) else {
                continue;
            };
            let exts_s: String = r.get(2)?;
            let exts: Vec<String> = serde_json::from_str(&exts_s).unwrap_or_default();
            rows.push(CategoryRow {
                id,
                name_key: r.get(1)?,
                extensions: exts,
                default_dir: r.get(3)?,
            });
        }
        Ok(rows)
    }

    pub fn match_category_by_ext(
        &self,
        ext_lower: &str,
    ) -> Result<Option<CategoryId>, StorageError> {
        let cats = self.list_categories()?;
        for c in cats {
            if c.extensions
                .iter()
                .any(|e| e.eq_ignore_ascii_case(ext_lower))
            {
                return Ok(Some(c.id));
            }
        }
        Ok(None)
    }
}
