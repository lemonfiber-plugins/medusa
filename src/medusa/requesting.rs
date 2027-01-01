//! A request carried to its end whoever still waits for it: in a task of its own, one at a
//! time for each series, answered with the series as it is known where Medusa takes longer
//! than its caller waits.

use std::sync::{Arc, PoisonError, Weak};
use std::time::Duration;

use lemonfiber_ports::service::{CuratedSeason, CuratedTitle, CuratorId, Failure, TitleRequest};
use tokio::sync::{oneshot, Mutex, SetOnce};
use tokio::time::{sleep, timeout};

use super::Medusa;

const TITLE_AFTER: Duration = Duration::from_secs(2);

const TITLE_WITHIN: Duration = Duration::from_secs(3);

/// How Medusa took a request.
#[derive(Clone, Copy)]
pub(super) enum Taken {
    /// It held the series already.
    Held,
    /// It is adding the series.
    Adding,
}

/// What the requests for one series under way at once share.
#[derive(Default)]
pub(super) struct Turn {
    alone: Mutex<()>,
    taken: SetOnce<Taken>,
}

impl Turn {
    /// Medusa took the request as `taken`, where it was not known to have taken one before.
    pub(super) fn is(&self, taken: Taken) {
        let _ = self.taken.set(taken);
    }
}

fn as_asked(title: CuratedTitle, request: &TitleRequest) -> CuratedTitle {
    CuratedTitle {
        id: Some(CuratorId::integer(request.reference)),
        monitored: true,
        seasons: title
            .seasons
            .into_iter()
            .map(|season| CuratedSeason {
                monitored: season.monitored || request.seasons.contains(&season.number),
                ..season
            })
            .collect(),
        ..title
    }
}

impl Medusa {
    fn turn(&self, reference: i64) -> Arc<Turn> {
        let mut turns = self.turns.lock().unwrap_or_else(PoisonError::into_inner);
        turns.retain(|_, turn| turn.strong_count() > 0);
        if let Some(turn) = turns.get(&reference).and_then(Weak::upgrade) {
            return turn;
        }
        let turn = Arc::new(Turn::default());
        turns.insert(reference, Arc::downgrade(&turn));
        turn
    }

    async fn looked_up(&self, reference: i64) -> Option<CuratedTitle> {
        self.lookup.as_ref()?.series(reference).await.ok()?
    }

    async fn known(&self, reference: i64, turn: &Turn) -> Option<CuratedTitle> {
        if let Taken::Adding = turn.taken.wait().await {
            if let Some(title) = self.looked_up(reference).await {
                return Some(title);
            }
        }
        self.held_as(reference).await.ok()?
    }

    async fn known_in_time(
        &self,
        request: &TitleRequest,
        turn: &Turn,
    ) -> Result<CuratedTitle, Failure> {
        sleep(TITLE_AFTER).await;
        timeout(TITLE_WITHIN, self.known(request.reference, turn))
            .await
            .ok()
            .flatten()
            .map(|title| as_asked(title, request))
            .ok_or_else(|| {
                self.endpoint.refused(&format!(
                    "Medusa has not finished with the request for the series with TheTVDB id {}, \
                     and its title is not known yet; the request is still being carried out",
                    request.reference
                ))
            })
    }

    async fn failed_unheard(&self, request: &TitleRequest, failure: &Failure) {
        let seasons: Vec<String> = request.seasons.iter().map(u32::to_string).collect();
        self.narrator
            .say(&format!(
                "the request for the series with TheTVDB id {}, seasons {}, failed after it was \
                 answered or its caller was gone: {failure}",
                request.reference,
                seasons.join(", ")
            ))
            .await;
    }

    pub(super) async fn requested(&self, request: &TitleRequest) -> Result<CuratedTitle, Failure> {
        let turn = self.turn(request.reference);
        let (answer, mut answered) = oneshot::channel();
        let (medusa, asked, shared) = (self.clone(), request.clone(), Arc::clone(&turn));
        tokio::spawn(async move {
            let came = {
                let _alone = shared.alone.lock().await;
                medusa.carried_out(&asked, &shared).await
            };
            if let Err(Err(failure)) = answer.send(came) {
                medusa.failed_unheard(&asked, &failure).await;
            }
        });
        tokio::select! {
            biased;
            Ok(came) = &mut answered => came,
            known = self.known_in_time(request, &turn) => {
                answered.close();
                answered.try_recv().unwrap_or(known)
            }
        }
    }
}

#[cfg(test)]
mod tests;
