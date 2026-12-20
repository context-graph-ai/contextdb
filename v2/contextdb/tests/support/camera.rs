// ---- the camera walkthrough of the docs, as three definitions ----

pub const WALKTHROUGH_BASE: &str = "\
-- The table the walkthrough writes to.
CREATE TABLE camera_checks (id INTEGER PRIMARY KEY, missed_checks INTEGER NOT NULL, notes TEXT);
";

pub const WALKTHROUGH_CAMERA: &str = "\
CREATE FUNCTION fill_camera_note AS 'UPDATE camera_checks SET notes = ''Check camera connection''
  WHERE id = $camera_checks.id AND missed_checks >= 3 AND notes IS NULL';
CREATE TRIGGER note_on_insert AFTER INSERT ON camera_checks FOR EACH ROW
  EXECUTE FUNCTION fill_camera_note();
CREATE EVENT TYPE check_added WHEN INSERT ON camera_checks;
CREATE SINK audit_log;
CREATE SINK alert_desk;
CREATE ROUTE to_audit EVENT check_added TO audit_log;
CREATE ROUTE to_alerts EVENT check_added TO alert_desk;
";

pub const WALKTHROUGH_SITE: &str = "\
CREATE OR REPLACE FUNCTION fill_camera_note AS 'UPDATE camera_checks SET notes = ''Inspect camera cable''
  WHERE id = $camera_checks.id AND missed_checks >= 3 AND notes IS NULL';
";

pub const CAMERA_FILES: [(&str, &str); 3] = [
    ("base.sql", WALKTHROUGH_BASE),
    ("camera.sql", WALKTHROUGH_CAMERA),
    ("site.sql", WALKTHROUGH_SITE),
];

pub fn camera_insert(id: u32, missed: u32) -> String {
    format!("INSERT INTO camera_checks (id, missed_checks) VALUES ({id}, {missed})")
}
