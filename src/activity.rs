use crate::limits::locked;
use crate::server::Shared;
use axum::body::Bytes;
use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{Duration, Instant};

const SECONDS_KEPT: usize = 60;
const STEP_MINUTES: u64 = 5;
const STEP: Duration = Duration::from_secs(STEP_MINUTES * 60);
const STEPS_KEPT: usize = 24 * 60 / STEP_MINUTES as usize;
const FRESH_FOR: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Default)]
struct Step {
    players: u64,
    updates: u64,
}

struct History {
    seconds: VecDeque<u64>,
    ticks: u64,
    steps: VecDeque<Step>,
    current: Step,
    current_since: Instant,
    counted: u64,
}

impl History {
    fn new(now: Instant) -> Self {
        Self {
            seconds: VecDeque::with_capacity(SECONDS_KEPT),
            ticks: 0,
            steps: VecDeque::with_capacity(STEPS_KEPT),
            current: Step::default(),
            current_since: now,
            counted: 0,
        }
    }

    fn note(&mut self, now: Instant, players: u64, total_updates: u64) {
        let updates = total_updates.saturating_sub(self.counted);
        self.counted = total_updates;
        self.ticks += 1;
        push(&mut self.seconds, SECONDS_KEPT, updates);
        self.current.players = self.current.players.max(players);
        self.current.updates += updates;
        let passed = now.duration_since(self.current_since).as_secs() / STEP.as_secs();
        for _ in 0..passed.min(STEPS_KEPT as u64) {
            push(&mut self.steps, STEPS_KEPT, std::mem::take(&mut self.current));
        }
        self.current_since += STEP * passed as u32;
    }

    fn age(&self, now: Instant) -> Duration {
        now.duration_since(self.current_since)
    }
}

fn push<T>(kept: &mut VecDeque<T>, most: usize, value: T) {
    if kept.len() == most {
        kept.pop_front();
    }
    kept.push_back(value);
}

pub struct Activity {
    history: Mutex<History>,
    answer: Mutex<Option<(Instant, Bytes)>>,
    started: Instant,
}

impl Default for Activity {
    fn default() -> Self {
        let now = Instant::now();
        Self { history: Mutex::new(History::new(now)), answer: Mutex::default(), started: now }
    }
}

impl Activity {
    pub fn note(&self, players: u64, total_updates: u64) {
        locked(&self.history).note(Instant::now(), players, total_updates);
    }

    pub fn answer(&self, shared: &Shared) -> Bytes {
        let mut answer = locked(&self.answer);
        if let Some((_, body)) = answer.as_ref().filter(|(at, _)| at.elapsed() < FRESH_FOR) {
            return body.clone();
        }
        let body = Bytes::from(self.describe(shared).to_string());
        *answer = Some((Instant::now(), body.clone()));
        body
    }

    fn describe(&self, shared: &Shared) -> serde_json::Value {
        let projects = shared.rooms.played();
        let saved = shared.store.as_ref().map(|store| store.usage().0);
        let history = locked(&self.history);
        let step_age = history.age(Instant::now()).as_secs();
        let players: Vec<u64> = history.steps.iter().map(|step| step.players).collect();
        let updates: Vec<u64> = history.steps.iter().map(|step| step.updates).collect();
        serde_json::json!({
            "players": shared.metrics.clients.get(),
            "projects": projects,
            "saved": saved,
            "updates": shared.metrics.updates.get(),
            "uptime": self.started.elapsed().as_secs(),
            "seconds": {"counted": history.ticks, "updates": history.seconds},
            "history": {"minutes": STEP_MINUTES, "age": step_age, "players": players, "updates": updates},
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_step_holds_the_most_players_and_every_update() {
        let start = Instant::now();
        let mut history = History::new(start);
        for (second, players, total) in [(1, 2, 10), (2, 7, 15), (299, 1, 15), (300, 3, 20), (301, 4, 21)] {
            history.note(start + Duration::from_secs(second), players, total);
        }
        assert_eq!(history.seconds, [10, 5, 0, 5, 1]);
        assert_eq!(history.steps.len(), 1);
        assert_eq!((history.steps[0].players, history.steps[0].updates), (7, 20));
        assert_eq!((history.current.players, history.current.updates), (4, 1));
    }

    #[test]
    fn the_age_belongs_to_the_last_finished_step_even_when_the_next_is_late() {
        let start = Instant::now();
        let after = |seconds: u64| start + Duration::from_secs(seconds);
        let mut history = History::new(start);
        history.note(after(301), 1, 0);
        assert_eq!((history.steps.len(), history.age(after(302))), (1, Duration::from_secs(2)));
        history.note(after(599), 1, 0);
        assert_eq!((history.steps.len(), history.age(after(600))), (1, Duration::from_secs(300)));
        history.note(after(601), 1, 0);
        assert_eq!((history.steps.len(), history.age(after(601))), (2, Duration::from_secs(1)));
    }

    #[test]
    fn only_a_day_is_kept() {
        let start = Instant::now();
        let mut history = History::new(start);
        for step in 1..=400 {
            history.note(start + STEP * step, u64::from(step), u64::from(step));
        }
        assert_eq!((history.steps.len(), history.seconds.len()), (STEPS_KEPT, SECONDS_KEPT));
        assert_eq!(history.steps.back().unwrap().players, 400);
        history.note(start + STEP * 100_000, 9, 400);
        assert_eq!(history.steps.len(), STEPS_KEPT);
        assert_eq!(history.steps.back().unwrap().players, 0);
    }
}
