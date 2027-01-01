use anyhow::{Context, Result};
use rusqlite::{params, Connection};

/// SQLite has no `ADD COLUMN IF NOT EXISTS`. Check the existing schema first
/// so opening an upgraded store again is a no-op.
///
/// Use only schema literals here. The ALTER statement interpolates all three
/// fragments directly into SQL.
pub(crate) fn add_column_if_missing(
    conn: &Connection,
    table: &'static str,
    column: &'static str,
    decl: &'static str,
) -> Result<()> {
    let exists: bool = conn
        .prepare(&format!(
            "SELECT 1 FROM pragma_table_info('{table}') WHERE name = ?1"
        ))
        .context("preparing pragma_table_info query")?
        .exists(params![column])
        .context("checking for existing column")?;
    if !exists {
        conn.execute(
            &format!("ALTER TABLE {table} ADD COLUMN {column} {decl}"),
            [],
        )
        .with_context(|| format!("adding {table}.{column}"))?;
    }
    Ok(())
}
