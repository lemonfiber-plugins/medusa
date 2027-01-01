use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use lemonfiber_fixtures::heard::Heard;
use lemonfiber_fixtures::http::Fake;
use lemonfiber_ports::http::{Method, Request, Response, Unreachable};
use lemonfiber_ports::media::Kind;
use lemonfiber_ports::service::{
    CuratedSeason, CuratedTitle, CuratorId, Failure, Fulfilling as _, TitleRequest,
};
use serde_json::{json, Value};
use tokio::time::{sleep, timeout, Instant};

use crate::lookup::Lookup;
use crate::medusa::tests::{asked, medusa, refused, so, why};
use crate::medusa::Medusa;

const BAD: i64 = 81189;

const SECOND: Duration = Duration::from_secs(1);

const SLOW: Duration = Duration::from_secs(18);

const IN_TIME: Duration = Duration::from_secs(5);

const LATER: Duration = Duration::from_secs(60);

/// A Medusa that takes `takes` to add a series, lists it from halfway, and holds no episode
/// of it before it is done.
struct House {
    takes: Duration,
    added: Option<Instant>,
    refuses: bool,
    silent_until: Option<Instant>,
    skipped: BTreeMap<String, (u32, i64)>,
}

impl House {
    fn listed(&self) -> bool {
        self.added
            .is_some_and(|added| added.elapsed() >= self.takes / 2)
    }

    fn done(&self) -> bool {
        self.added
            .is_some_and(|added| added.elapsed() >= self.takes)
    }

    fn series(&self) -> Value {
        if self.listed() {
            json!([{ "id": { "tvdb": BAD, "slug": "tvdb81189" }, "title": "Breaking Bad", "year": { "start": 2008 }, "config": { "defaultEpisodeStatus": "Skipped" } }])
        } else {
            json!([])
        }
    }

    fn episodes(&self) -> Value {
        let named = |status: i64| if status == 3 { "Wanted" } else { "Skipped" };
        if !self.done() {
            return json!([]);
        }
        self.skipped
            .iter()
            .map(|(slug, (season, status))| {
                json!({ "slug": slug, "season": season, "episode": 1, "status": named(*status) })
            })
            .collect()
    }

    fn wants(&mut self, patch: &Value) -> Value {
        let mut saved = serde_json::Map::new();
        for slug in patch.as_object().into_iter().flat_map(|patch| patch.keys()) {
            if let Some((_, status)) = self.skipped.get_mut(slug) {
                *status = 3;
            }
            saved.insert(slug.clone(), json!({ "status": 200 }));
        }
        Value::Object(saved)
    }

    fn answers(&mut self, request: &Request) -> Option<(u16, Value)> {
        if self
            .silent_until
            .is_some_and(|until| Instant::now() < until)
        {
            return None;
        }
        let path = request.url.split("/api/v2").nth(1).unwrap_or_default();
        let body: Value = request
            .body
            .as_deref()
            .and_then(|body| serde_json::from_str(body).ok())
            .unwrap_or_default();
        Some(match (request.method, path) {
            (Method::Get, "/config/main") => (200, json!({ "rootDirs": ["0", "/data/tv"] })),
            (Method::Get, "/config/consts") => (
                200,
                json!({ "qualities": { "presets": [{ "value": 328, "name": "HD720p" }] } }),
            ),
            (Method::Post, "/series") if self.refuses => (409, json!({ "error": "No room" })),
            (Method::Post, "/series") => {
                self.added = Some(Instant::now());
                (201, json!({}))
            }
            (Method::Get, "/series/tvdb81189?detailed=true") => (
                200,
                json!({ "showQueueStatus": [{ "action": "isBeingAdded", "active": !self.done() }] }),
            ),
            (Method::Patch, "/series/tvdb81189/episodes") => (207, self.wants(&body)),
            (Method::Delete, "/series/tvdb81189") => {
                self.added = None;
                (204, json!({}))
            }
            (Method::Get, path) if path.contains("/episodes") => (200, self.episodes()),
            (Method::Get, _) => (200, self.series()),
            _ => (200, json!({})),
        })
    }
}

fn house(takes: Duration) -> Arc<Mutex<House>> {
    Arc::new(Mutex::new(House {
        takes,
        added: None,
        refuses: false,
        silent_until: None,
        skipped: BTreeMap::from([
            ("s01e01".to_owned(), (1, 5)),
            ("s02e01".to_owned(), (2, 5)),
            ("s03e01".to_owned(), (3, 5)),
        ]),
    }))
}

fn set(house: &Arc<Mutex<House>>, change: impl FnOnce(&mut House)) {
    change(&mut house.lock().unwrap_or_else(PoisonError::into_inner));
}

fn reached(house: &Arc<Mutex<House>>) -> Arc<Fake> {
    let house = Arc::clone(house);
    Fake::handing(move |request| {
        let answered = house
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .answers(&request)
            .map(|(status, body)| Response {
                status,
                headers: Vec::new(),
                body: body.to_string(),
            })
            .ok_or_else(|| Unreachable::once(&request.url, "busy"));
        Box::pin(async move { answered })
    })
}

struct Known(Duration);

#[async_trait]
impl Lookup for Known {
    async fn series(&self, id: i64) -> Result<Option<CuratedTitle>, Failure> {
        sleep(self.0).await;
        Ok(Some(CuratedTitle {
            reference: id,
            id: None,
            title: "Breaking Bad, looked up".to_owned(),
            year: Some(2008),
            monitored: false,
            files: 0,
            seasons: vec![season(1, false, 7), season(2, false, 13)],
        }))
    }
}

fn season(number: u32, monitored: bool, episodes: u32) -> CuratedSeason {
    CuratedSeason {
        number,
        monitored,
        files: 0,
        episodes,
    }
}

fn unlooking(fake: &Arc<Fake>) -> (Medusa, Arc<Heard>) {
    let heard = Arc::new(Heard::default());
    let medusa = medusa(fake).pausing(SECOND).saying_to(heard.clone());
    (medusa, heard)
}

fn looking(fake: &Arc<Fake>) -> (Medusa, Arc<Heard>) {
    let (medusa, heard) = unlooking(fake);
    (
        medusa.looking_up(Some(Arc::new(Known(Duration::ZERO)))),
        heard,
    )
}

fn asking(seasons: &[u32]) -> TitleRequest {
    TitleRequest {
        reference: BAD,
        root_folder: "/data/tv".to_owned(),
        quality_profile: 328,
        seasons: seasons.to_vec(),
        anime: false,
        later_seasons: false,
        search: true,
    }
}

fn wanted(house: &Arc<Mutex<House>>) -> Vec<String> {
    house
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .skipped
        .iter()
        .filter(|(_, (_, status))| *status == 3)
        .map(|(slug, _)| slug.clone())
        .collect()
}

fn times(fake: &Fake, method: Method, path: &str) -> usize {
    asked(fake)
        .iter()
        .filter(|(by, at, _)| *by == method && at == &format!("/api/v2{path}"))
        .count()
}

fn still_carried() -> String {
    so(refused(
        "Medusa has not finished with the request for the series with TheTVDB id 81189, and its \
         title is not known yet; the request is still being carried out",
    ))
}

#[tokio::test(start_paused = true)]
async fn a_series_medusa_adds_at_once_is_answered_as_medusa_holds_it() {
    let house = house(SECOND);
    let fake = reached(&house);
    let (medusa, heard) = looking(&fake);
    assert_eq!(
        medusa.request(Kind::Tv, &asking(&[1])).await.ok(),
        Some(CuratedTitle {
            reference: BAD,
            id: Some(CuratorId::from(BAD)),
            title: "Breaking Bad".to_owned(),
            year: Some(2008),
            monitored: true,
            files: 0,
            seasons: vec![season(1, true, 1), season(2, false, 1), season(3, false, 1)],
        })
    );
    assert!(heard.said().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_slow_add_is_answered_in_time_as_looked_up_and_carried_to_its_end_once() {
    let house = house(SLOW);
    let fake = reached(&house);
    let (medusa, heard) = looking(&fake);
    let began = Instant::now();
    assert_eq!(
        medusa.request(Kind::Tv, &asking(&[2])).await.ok(),
        Some(CuratedTitle {
            reference: BAD,
            id: Some(CuratorId::from(BAD)),
            title: "Breaking Bad, looked up".to_owned(),
            year: Some(2008),
            monitored: true,
            files: 0,
            seasons: vec![season(1, false, 7), season(2, true, 13)],
        })
    );
    assert!(began.elapsed() <= IN_TIME);
    assert_eq!(wanted(&house), Vec::<String>::new());
    sleep(LATER).await;
    assert_eq!(wanted(&house), ["s02e01"]);
    assert_eq!(times(&fake, Method::Post, "/series"), 1);
    assert_eq!(times(&fake, Method::Put, "/search/backlog"), 1);
    assert_eq!(times(&fake, Method::Patch, "/series/tvdb81189"), 1);
    assert!(heard.said().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_request_whose_caller_hung_up_is_carried_to_its_end() {
    let house = house(SLOW);
    let fake = reached(&house);
    let (medusa, _) = looking(&fake);
    assert!(timeout(SECOND, medusa.request(Kind::Tv, &asking(&[1, 2])))
        .await
        .is_err());
    sleep(LATER).await;
    assert_eq!(wanted(&house), ["s01e01", "s02e01"]);
    assert_eq!(times(&fake, Method::Put, "/search/backlog"), 1);
}

#[tokio::test(start_paused = true)]
async fn two_requests_at_once_add_the_series_once_and_want_the_seasons_of_both() {
    let house = house(SLOW);
    let fake = reached(&house);
    let (medusa, heard) = looking(&fake);
    let (first, third) = (asking(&[1]), asking(&[3]));
    let (one, other) = tokio::join!(
        medusa.request(Kind::Tv, &first),
        medusa.request(Kind::Tv, &third),
    );
    assert!(one.is_ok());
    assert!(other.is_ok());
    sleep(LATER).await;
    assert_eq!(wanted(&house), ["s01e01", "s03e01"]);
    assert_eq!(times(&fake, Method::Post, "/series"), 1);
    assert!(heard.said().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_request_waits_on_no_other_series() {
    let house = house(SLOW);
    let fake = reached(&house);
    let (medusa, _) = looking(&fake);
    let other = TitleRequest {
        reference: BAD + 1,
        ..asking(&[1])
    };
    let (bad, other) = (asking(&[1]), other);
    let _ = tokio::join!(
        timeout(SECOND, medusa.request(Kind::Tv, &bad)),
        timeout(SECOND, medusa.request(Kind::Tv, &other)),
    );
    assert_eq!(times(&fake, Method::Post, "/series"), 2);
}

#[tokio::test(start_paused = true)]
async fn what_the_requests_for_a_series_share_goes_with_the_last_of_them() {
    let house = house(SECOND);
    let (medusa, _) = looking(&reached(&house));
    let held = medusa.turn(BAD);
    assert!(Arc::ptr_eq(&held, &medusa.turn(BAD)));
    drop(held);
    let _other = medusa.turn(BAD + 1);
    let kept: Vec<i64> = medusa
        .turns
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .keys()
        .copied()
        .collect();
    assert_eq!(kept, [BAD + 1]);
}

#[tokio::test(start_paused = true)]
async fn a_slow_add_holding_none_of_the_seasons_is_taken_out_again_and_said() {
    let house = house(SLOW);
    let fake = reached(&house);
    let (medusa, heard) = looking(&fake);
    assert!(medusa
        .request(Kind::Tv, &asking(&[2015, 2016]))
        .await
        .is_ok());
    assert!(heard.said().is_empty());
    sleep(LATER).await;
    assert_eq!(times(&fake, Method::Delete, "/series/tvdb81189"), 1);
    let failure = refused(
        "Medusa holds none of the seasons asked for (2015, 2016) of the series with TheTVDB id \
         81189, holding seasons 1, 2, 3, so the series was taken out again",
    );
    assert_eq!(
        heard.said(),
        [format!(
            "the request for the series with TheTVDB id 81189, seasons 2015, 2016, failed after \
             it was answered or its caller was gone: {failure}"
        )]
    );
}

#[tokio::test(start_paused = true)]
async fn a_refusal_in_time_is_answered_and_not_said() {
    let house = house(SLOW);
    set(&house, |house| house.refuses = true);
    let (medusa, heard) = looking(&reached(&house));
    assert_eq!(
        why(medusa.request(Kind::Tv, &asking(&[1])).await),
        so(refused("HTTP 409: No room"))
    );
    sleep(LATER).await;
    assert!(heard.said().is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_add_medusa_never_finishes_is_said_and_nothing_more_is_written() {
    let house = house(Duration::from_secs(3600));
    let fake = reached(&house);
    let (medusa, heard) = looking(&fake);
    assert!(medusa.request(Kind::Tv, &asking(&[1])).await.is_ok());
    sleep(Duration::from_secs(590)).await;
    assert!(heard.said().is_empty());
    sleep(LATER).await;
    assert!(heard
        .said()
        .concat()
        .ends_with("Medusa had not finished adding the series with TheTVDB id 81189 in time"));
    assert_eq!(times(&fake, Method::Patch, "/series/tvdb81189"), 0);
    assert_eq!(times(&fake, Method::Put, "/search/backlog"), 0);
}

#[tokio::test(start_paused = true)]
async fn a_medusa_that_stops_answering_while_it_adds_is_waited_for() {
    let house = house(SLOW);
    let (medusa, heard) = looking(&reached(&house));
    assert!(medusa.request(Kind::Tv, &asking(&[1])).await.is_ok());
    set(&house, |house| {
        house.silent_until = Some(Instant::now() + LATER);
    });
    sleep(LATER * 2).await;
    assert_eq!(wanted(&house), ["s01e01"]);
    assert!(heard.said().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_medusa_that_never_answers_again_while_it_adds_is_said() {
    let house = house(SLOW);
    let (medusa, heard) = looking(&reached(&house));
    assert!(medusa.request(Kind::Tv, &asking(&[1])).await.is_ok());
    set(&house, |house| {
        house.silent_until = Some(Instant::now() + LATER * 60);
    });
    sleep(LATER * 11).await;
    let silence = Failure::Unavailable {
        service: "medusa".to_owned(),
    };
    assert!(heard.said().concat().ends_with(&silence.to_string()));
}

#[tokio::test(start_paused = true)]
async fn with_no_lookup_a_slow_add_is_named_once_medusa_lists_it() {
    let listing = house(Duration::from_secs(7));
    let (medusa, _) = unlooking(&reached(&listing));
    assert_eq!(
        why(medusa.request(Kind::Tv, &asking(&[1])).await),
        still_carried()
    );
    sleep(LATER).await;
    assert_eq!(wanted(&listing), ["s01e01"]);

    let listed = house(Duration::from_secs(4));
    let (medusa, _) = unlooking(&reached(&listed));
    assert_eq!(
        medusa
            .request(Kind::Tv, &asking(&[1]))
            .await
            .ok()
            .map(|title| (title.title, title.id, title.monitored)),
        Some(("Breaking Bad".to_owned(), Some(CuratorId::from(BAD)), true))
    );
    assert_eq!(wanted(&listed), Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn a_lookup_that_answers_too_late_leaves_the_request_carried_out() {
    let house = house(SLOW);
    let (medusa, _) = unlooking(&reached(&house));
    let medusa = medusa.looking_up(Some(Arc::new(Known(LATER))));
    let began = Instant::now();
    assert_eq!(
        why(medusa.request(Kind::Tv, &asking(&[1])).await),
        still_carried()
    );
    assert!(began.elapsed() <= IN_TIME + Duration::from_millis(10));
    sleep(LATER).await;
    assert_eq!(wanted(&house), ["s01e01"]);
}

#[tokio::test(start_paused = true)]
async fn a_series_still_being_added_when_it_is_asked_for_again_is_waited_for() {
    let house = house(SLOW);
    set(&house, |house| {
        house.added = Some(Instant::now());
        house.takes = Duration::from_secs(20);
    });
    sleep(Duration::from_secs(10)).await;
    let fake = reached(&house);
    let (medusa, _) = looking(&fake);
    assert_eq!(
        medusa
            .request(Kind::Tv, &asking(&[2]))
            .await
            .ok()
            .map(|title| title.title),
        Some("Breaking Bad".to_owned())
    );
    assert_eq!(wanted(&house), Vec::<String>::new());
    sleep(LATER).await;
    assert_eq!(wanted(&house), ["s02e01"]);
    assert_eq!(times(&fake, Method::Post, "/series"), 0);
    assert_eq!(times(&fake, Method::Put, "/search/backlog"), 1);
}

#[tokio::test(start_paused = true)]
async fn a_series_it_holds_is_requested_naming_no_folder_and_no_profile() {
    let house = house(Duration::ZERO);
    set(&house, |house| house.added = Some(Instant::now()));
    let fake = reached(&house);
    let (medusa, _) = looking(&fake);
    let request = TitleRequest {
        root_folder: String::new(),
        quality_profile: 0,
        ..asking(&[3])
    };
    assert!(medusa.request(Kind::Tv, &request).await.is_ok());
    assert_eq!(wanted(&house), ["s03e01"]);
}
