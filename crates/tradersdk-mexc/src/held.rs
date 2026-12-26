//! The open positions of the futures account, as its private stream tells them.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde_json::Value;

use crate::wire::PositionRow;

/// What is known about the open positions while an account stream runs.
///
/// MEXC pushes a position when it changes. The others come from the list that
/// the stream reads after its sign-in. A position that is not here may still be
/// open: ask MEXC then.
#[derive(Clone, Default)]
pub(crate) struct Held {
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    open: Vec<PositionRow>,
    /// Grows when positions are taken out. A list asked for before that may
    /// still have them.
    removals: u64,
}

/// The moment a list of positions was asked for.
#[derive(Clone, Copy, PartialEq)]
pub(crate) struct Asked(u64);

impl Held {
    /// The open position on this side of a contract. `None` when it is not
    /// known, or when there seem to be two of them.
    pub fn find(&self, native: &str, position_type: i64) -> Option<PositionRow> {
        let state = self.lock();
        let mut rows = state
            .open
            .iter()
            .filter(|row| row.symbol == native && row.position_type == position_type);
        let row = rows.next()?;
        rows.next().is_none().then(|| row.clone())
    }

    /// Know nothing until the stream tells more.
    pub fn forget(&self) {
        self.lock().clear();
    }

    /// Take a pushed position. One that cannot be read may hide a change, so
    /// nothing is known after it.
    pub fn update(&self, pushed: Value) {
        let row = serde_json::from_value::<PositionRow>(pushed).ok();
        let mut state = self.lock();
        match row.filter(PositionRow::is_complete) {
            Some(row) => state.put(row),
            None => state.clear(),
        }
    }

    /// Call this before the list is asked for.
    pub fn asking(&self) -> Asked {
        Asked(self.lock().removals)
    }

    /// Take the list of open positions, unless it can be out of date.
    pub fn fill(&self, asked: Asked, rows: Vec<PositionRow>) {
        let mut state = self.lock();
        if asked != Asked(state.removals) {
            return;
        }
        for row in rows.into_iter().filter(PositionRow::is_complete) {
            state.put(row);
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    fn clear(&mut self) {
        self.open.clear();
        self.removals += 1;
    }

    fn put(&mut self, row: PositionRow) {
        let known = self
            .open
            .iter()
            .position(|open| open.position_id == row.position_id);
        if !row.is_open() {
            self.removals += 1;
            if let Some(index) = known {
                self.open.swap_remove(index);
            }
            return;
        }
        match known {
            Some(index) if self.open[index].is_newer_than(&row) => {}
            Some(index) => self.open[index] = row,
            None => self.open.push(row),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn pushed(id: i64, version: i64, open_type: i64, contracts: i64) -> Value {
        json!({
            "positionId": id, "symbol": "BTC_USDT", "positionType": 1,
            "openType": open_type, "holdVol": contracts, "version": version,
            "state": if contracts == 0 { 3 } else { 1 },
        })
    }

    fn rows(list: &[Value]) -> Vec<PositionRow> {
        let read = |row: &Value| serde_json::from_value(row.clone()).unwrap();
        list.iter().map(read).collect()
    }

    fn known(held: &Held) -> Option<(String, i64)> {
        let row = held.find("BTC_USDT", 1)?;
        Some((row.position_id, row.open_type))
    }

    #[test]
    fn a_newer_version_wins_over_the_list() {
        let held = Held::default();
        let asked = held.asking();
        held.update(pushed(11, 5, 1, 30));
        held.fill(asked, rows(&[pushed(11, 4, 2, 10)]));
        assert_eq!(known(&held), Some(("11".into(), 1)));
        held.fill(asked, rows(&[pushed(11, 6, 2, 10)]));
        assert_eq!(known(&held), Some(("11".into(), 2)));
    }

    #[test]
    fn a_list_does_not_bring_a_closed_position_back() {
        let held = Held::default();
        let asked = held.asking();
        held.update(pushed(11, 5, 1, 0));
        held.fill(asked, rows(&[pushed(11, 4, 1, 30)]));
        assert_eq!(known(&held), None);

        // Nor one from before a lost connection.
        let asked = held.asking();
        held.forget();
        held.fill(asked, rows(&[pushed(11, 4, 1, 30)]));
        assert_eq!(known(&held), None);
    }

    #[test]
    fn two_positions_on_one_side_are_not_certain() {
        let held = Held::default();
        held.update(pushed(11, 1, 1, 30));
        held.update(pushed(12, 1, 1, 30));
        assert_eq!(known(&held), None);
        held.update(pushed(11, 2, 1, 0));
        assert_eq!(known(&held), Some(("12".into(), 1)));
        assert!(held.find("BTC_USDT", 2).is_none());
    }

    #[test]
    fn nothing_is_known_after_a_message_that_cannot_be_read() {
        for broken in [json!("?"), json!({"positionId": 11}), pushed(12, 1, 7, 5)] {
            let held = Held::default();
            held.update(pushed(11, 1, 1, 30));
            held.update(broken);
            assert_eq!(known(&held), None);
        }
    }
}
