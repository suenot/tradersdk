//! Per-subject sequence check, pure so it is tested without a broker.

use std::collections::HashMap;

/// What to do with a received message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// Next in order: use it.
    Accept,
    /// Already covered (a duplicate, or a book delta already inside the snapshot): drop it.
    Skip,
    /// Messages were lost before this one. `expected` is `None` when the edge restarted
    /// (new epoch). The message itself is still valid and used after the gap is handled.
    Gap { expected: Option<u64>, got: u64 },
}

#[derive(Default, Debug)]
pub struct Sequencer {
    last: HashMap<String, (String, u64)>,
}

impl Sequencer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Check `seq` of `epoch` on `subject` and remember it.
    pub fn check(&mut self, subject: &str, epoch: &str, seq: u64) -> Verdict {
        let verdict = match self.last.get(subject) {
            None => Verdict::Accept,
            Some((e, _)) if e != epoch => Verdict::Gap {
                expected: None,
                got: seq,
            },
            Some((_, last)) if seq <= *last => return Verdict::Skip,
            Some((_, last)) if seq == last + 1 => Verdict::Accept,
            Some((_, last)) => Verdict::Gap {
                expected: Some(last + 1),
                got: seq,
            },
        };
        self.last
            .insert(subject.to_string(), (epoch.to_string(), seq));
        verdict
    }

    /// A snapshot covers `subject` up to `seq` of `epoch`: later deltas continue from it,
    /// earlier ones are skipped.
    pub fn reset(&mut self, subject: &str, epoch: &str, seq: u64) {
        self.last
            .insert(subject.to_string(), (epoch.to_string(), seq));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn in_order_duplicates_and_holes() {
        let mut s = Sequencer::new();
        assert_eq!(s.check("a", "e1", 5), Verdict::Accept);
        assert_eq!(s.check("a", "e1", 6), Verdict::Accept);
        assert_eq!(s.check("a", "e1", 6), Verdict::Skip);
        assert_eq!(
            s.check("a", "e1", 9),
            Verdict::Gap {
                expected: Some(7),
                got: 9
            }
        );
        assert_eq!(s.check("a", "e1", 10), Verdict::Accept);
        assert_eq!(s.check("b", "e1", 1), Verdict::Accept);
    }

    #[test]
    fn new_epoch_is_a_gap_and_snapshot_floor_skips_old_deltas() {
        let mut s = Sequencer::new();
        s.check("a", "e1", 3);
        assert_eq!(
            s.check("a", "e2", 1),
            Verdict::Gap {
                expected: None,
                got: 1
            }
        );
        s.reset("a", "e2", 40);
        assert_eq!(s.check("a", "e2", 39), Verdict::Skip);
        assert_eq!(s.check("a", "e2", 40), Verdict::Skip);
        assert_eq!(s.check("a", "e2", 41), Verdict::Accept);
    }
}
