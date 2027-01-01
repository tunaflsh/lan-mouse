use std::{
    cell::Cell,
    collections::HashSet,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use input_capture::{
    CaptureEvent, CaptureHandle, CaptureProxyEvent, InputCaptureProxy, Position, WindowIdentifier,
};
use input_event::{Event, KeyboardEvent, scancode};
use lan_mouse_proto::ProtoEvent;
use local_channel::mpsc::{Receiver, Sender, channel};
use tokio::task::{JoinHandle, spawn_local};
use tokio_util::sync::CancellationToken;

use crate::connect::LanMouseConnection;

pub(crate) struct Capture {
    cancellation_token: CancellationToken,
    request_tx: Sender<CaptureRequest>,
    task: JoinHandle<()>,
    event_rx: Receiver<ICaptureEvent>,
}

pub(crate) enum ICaptureEvent {
    /// a client was entered
    CaptureBegin { handle: CaptureHandle, center: bool },
    /// capture disabled
    CaptureDisabled,
    /// capture disabled
    CaptureEnabled,
    /// A (new) client was entered and is connected.
    /// In contrast to [`ICaptureEvent::CaptureBegin`] this
    /// event is not triggered for unreachable clients and only
    /// when the capture was explicitly released in the meantime by
    /// either the remote client leaving its device region,
    /// a new device entering the screen or the release bind.
    ClientEntered(u64),
    /// The previously active client was left, i.e. capture
    /// was released for the given handle. Mirrors
    /// [`ICaptureEvent::ClientEntered`] for the leave side
    /// and fires on every release path (release-bind chord,
    /// remote `Leave`, explicit `Release` request, send
    /// failure, end or failure of the capture, or destroy of
    /// the active capture), provided that the client was entered before.
    ClientLeft(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CaptureType {
    /// a normal input capture
    Default,
    /// A capture only interested in [`CaptureEvent::Begin`] events.
    /// The capture is released immediately, if there is no
    /// Default capture at the same position.
    EnterOnly,
}

#[derive(Clone, Debug)]
enum CaptureRequest {
    /// capture must release the mouse
    Release,
    /// add a capture client
    Create(CaptureHandle, Position, CaptureType),
    /// destory a capture client
    Destroy(CaptureHandle),
    /// update whether an incoming peer is currently entered
    SetIncomingEntered(CaptureHandle, bool),
    /// reenable input capture
    Reenable,
    /// start capturing at a position without a pointer crossing
    Activate(lan_mouse_ipc::Position),
    /// center the local pointer on the output facing `pos`
    CenterPointer(lan_mouse_ipc::Position),
    /// set release bind
    SetReleaseBind(Vec<scancode::Linux>),
}

impl Capture {
    pub(crate) fn new(
        backend: Option<input_capture::Backend>,
        conn: LanMouseConnection,
        release_bind: Vec<scancode::Linux>,
        window_identifier: Arc<Mutex<Option<WindowIdentifier>>>,
        notify_startup: Option<CancellationToken>,
    ) -> Self {
        let (request_tx, request_rx) = channel();
        let (event_tx, event_rx) = channel();
        let cancellation_token = CancellationToken::new();
        let capture_task = CaptureTask {
            active_client: None,
            capture: InputCaptureProxy::new(backend, window_identifier, notify_startup),
            cancellation_token: cancellation_token.clone(),
            captures: Default::default(),
            conn,
            event_tx,
            request_rx,
            release_bind,
            serial: 0,
            ipc_begin: IpcTracker::default(),
            ipc_active_pos: None,
        };
        let task = spawn_local(capture_task.run());
        Self {
            cancellation_token,
            request_tx,
            task,
            event_rx,
        }
    }

    pub(crate) fn reenable(&self) {
        self.request_tx
            .send(CaptureRequest::Reenable)
            .expect("channel closed");
    }

    /// Leaves the active client and returns the events that are still to be handled.
    pub(crate) async fn terminate(&mut self) -> Vec<ICaptureEvent> {
        self.cancellation_token.cancel();
        log::debug!("terminating capture");
        if let Err(e) = (&mut self.task).await {
            log::warn!("{e}");
        }
        let mut events = vec![];
        while let Some(event) = self.event_rx.recv().await {
            events.push(event);
        }
        events
    }

    pub(crate) fn create(
        &self,
        handle: CaptureHandle,
        pos: lan_mouse_ipc::Position,
        capture_type: CaptureType,
    ) {
        let pos = to_capture_pos(pos);
        self.request_tx
            .send(CaptureRequest::Create(handle, pos, capture_type))
            .expect("channel closed");
    }

    pub(crate) fn destroy(&self, handle: CaptureHandle) {
        self.request_tx
            .send(CaptureRequest::Destroy(handle))
            .expect("channel closed");
    }

    pub(crate) fn set_incoming_entered(&self, handle: CaptureHandle, entered: bool) {
        self.request_tx
            .send(CaptureRequest::SetIncomingEntered(handle, entered))
            .expect("channel closed");
    }

    pub(crate) fn release(&self) {
        self.request_tx
            .send(CaptureRequest::Release)
            .expect("channel closed");
    }

    /// enter the client at `pos` without moving the pointer there.
    pub(crate) fn activate(&self, pos: lan_mouse_ipc::Position) {
        self.request_tx
            .send(CaptureRequest::Activate(pos))
            .expect("channel closed");
    }

    /// center the local pointer on the output facing `pos`.
    pub(crate) fn center_pointer(&self, pos: lan_mouse_ipc::Position) {
        self.request_tx
            .send(CaptureRequest::CenterPointer(pos))
            .expect("channel closed");
    }

    pub(crate) async fn event(&mut self) -> ICaptureEvent {
        self.event_rx.recv().await.expect("channel closed")
    }

    pub(crate) fn set_release_bind(&mut self, bind: Vec<scancode::Linux>) {
        let _ = self.request_tx.send(CaptureRequest::SetReleaseBind(bind));
    }
}

/// debounce a statement `$st`, i.e. the statement is executed only if the
/// time since the previous execution is at least `$dur`.
/// `$prev` is used to keep track of this timestamp
macro_rules! debounce {
    ($prev:ident, $dur:expr, $st:stmt) => {
        let exec = match $prev.get() {
            None => true,
            Some(instant) if instant.elapsed() > $dur => true,
            _ => false,
        };
        if exec {
            $prev.replace(Some(Instant::now()));
            $st
        }
    };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BeginAction {
    Release,
    Ignore,
    EnterClient,
}

const IPC_ENTER_TIMEOUT: Duration = Duration::from_secs(2);

struct PendingIpcBegin {
    pos: Position,
    at: Instant,
    seen: HashSet<CaptureHandle>,
}

/// Tracks an explicit IPC activation across all handles sharing the same
/// position during the `CaptureEvent::Begin` fan-out.
#[derive(Default)]
struct IpcTracker {
    pending: Option<PendingIpcBegin>,
}

impl IpcTracker {
    fn arm(&mut self, pos: Position, now: Instant) {
        self.pending = Some(PendingIpcBegin {
            pos,
            at: now,
            seen: HashSet::new(),
        });
    }

    fn clear(&mut self) {
        self.pending = None;
    }

    fn take_begin(
        &mut self,
        handle: CaptureHandle,
        pos: Position,
        now: Instant,
        handles_at_pos: impl Iterator<Item = CaptureHandle>,
    ) -> bool {
        let Some(pending) = self.pending.as_mut() else {
            return false;
        };
        if pending.pos != pos
            || now.saturating_duration_since(pending.at) >= IPC_ENTER_TIMEOUT
            || !pending.seen.insert(handle)
        {
            self.pending = None;
            return false;
        }
        let all_seen = handles_at_pos
            .into_iter()
            .all(|h| pending.seen.contains(&h));
        if all_seen {
            self.pending = None;
        }
        true
    }
}

#[derive(Default)]
struct Captures {
    entries: Vec<(CaptureHandle, Position, CaptureType)>,
    entered_incoming: HashSet<CaptureHandle>,
}

impl Captures {
    fn add(&mut self, handle: CaptureHandle, pos: Position, capture_type: CaptureType) {
        self.entries.push((handle, pos, capture_type));
        if capture_type == CaptureType::EnterOnly {
            self.entered_incoming.insert(handle);
        }
    }

    fn remove(&mut self, handle: CaptureHandle) {
        self.entries.retain(|&(h, ..)| handle != h);
        self.entered_incoming.remove(&handle);
    }

    fn set_incoming_entered(&mut self, handle: CaptureHandle, entered: bool) {
        if entered {
            if self
                .entries
                .iter()
                .any(|&(h, _, t)| h == handle && t == CaptureType::EnterOnly)
            {
                self.entered_incoming.insert(handle);
            }
        } else {
            self.entered_incoming.remove(&handle);
        }
    }

    fn is_default_at(&self, pos: Position) -> bool {
        self.entries
            .iter()
            .any(|&(_, p, t)| p == pos && t == CaptureType::Default)
    }

    fn has_entered_incoming_at(&self, pos: Position) -> bool {
        self.entries.iter().any(|&(h, p, t)| {
            p == pos && t == CaptureType::EnterOnly && self.entered_incoming.contains(&h)
        })
    }

    fn get_pos(&self, handle: CaptureHandle) -> Position {
        self.entries
            .iter()
            .find(|(h, ..)| *h == handle)
            .expect("no such capture")
            .1
    }

    fn get_type(&self, handle: CaptureHandle) -> CaptureType {
        self.entries
            .iter()
            .find(|(h, ..)| *h == handle)
            .expect("no such capture")
            .2
    }

    fn handles_at(&self, pos: Position) -> impl Iterator<Item = CaptureHandle> + '_ {
        self.entries
            .iter()
            .filter(move |&&(_, p, _)| p == pos)
            .map(|&(h, _, _)| h)
    }

    fn begin_action(&self, handle: CaptureHandle) -> BeginAction {
        let pos = self.get_pos(handle);
        match self.get_type(handle) {
            CaptureType::EnterOnly => {
                if self.has_entered_incoming_at(pos) || !self.is_default_at(pos) {
                    BeginAction::Release
                } else {
                    BeginAction::Ignore
                }
            }
            CaptureType::Default => {
                if self.has_entered_incoming_at(pos) {
                    BeginAction::Release
                } else {
                    BeginAction::EnterClient
                }
            }
        }
    }
}

struct CaptureTask {
    active_client: Option<CaptureHandle>,
    capture: InputCaptureProxy,
    cancellation_token: CancellationToken,
    captures: Captures,
    conn: LanMouseConnection,
    event_tx: Sender<ICaptureEvent>,
    release_bind: Vec<scancode::Linux>,
    request_rx: Receiver<CaptureRequest>,
    /// serial of the last [`ProtoEvent::Enter`]
    serial: u32,
    ipc_begin: IpcTracker,
    ipc_active_pos: Option<Position>,
}

impl CaptureTask {
    async fn run(mut self) {
        loop {
            tokio::select! {
                event = self.capture.event() => match event {
                    CaptureProxyEvent::Enabled => self.send_event(ICaptureEvent::CaptureEnabled),
                    CaptureProxyEvent::Disabled => {
                        self.send_event(ICaptureEvent::CaptureDisabled);
                        // the active client does not notice that capture failed
                        self.release_capture().await;
                    }
                    CaptureProxyEvent::Capture(handle, event) => {
                        self.handle_capture_event(handle, event).await
                    }
                },
                (handle, event) = self.conn.recv() => self.handle_response(handle, event).await,
                r = self.request_rx.recv() => self.handle_request(r.expect("channel closed")).await,
                _ = self.cancellation_token.cancelled() => break,
            }
        }
        self.release_capture().await;
        self.capture.terminate().await;
    }

    fn send_event(&self, event: ICaptureEvent) {
        self.event_tx.send(event).expect("channel closed");
    }

    async fn handle_request(&mut self, request: CaptureRequest) {
        match request {
            CaptureRequest::Reenable => self.capture.reenable(),
            CaptureRequest::Release => self.release_capture_with(true, None).await,
            CaptureRequest::CenterPointer(pos) => {
                self.capture.center_pointer(to_capture_pos(pos));
            }
            CaptureRequest::Activate(pos) => {
                if self.active_client.is_some() {
                    log::debug!("already capturing, ignoring activate request for {pos}");
                } else {
                    log::info!("activating capture at {pos}");
                    let capture_pos = to_capture_pos(pos);
                    if self.capture.can_activate() {
                        self.ipc_begin.arm(capture_pos, Instant::now());
                    }
                    self.capture.activate(capture_pos);
                }
            }
            CaptureRequest::Create(h, p, t) => {
                self.captures.add(h, p, t);
                self.capture.create(h, p);
            }
            CaptureRequest::Destroy(h) => {
                // If the capture we're tearing down is the
                // currently-active one, treat this as a
                // release for hook purposes. The release_capture
                // path also clears active_client and flushes
                // pressed-key state to the peer; without this,
                // `cli deactivate` (or a hostname change
                // re-creating the client) would skip leave_hook.
                if self.active_client == Some(h) {
                    let center = self.ipc_active_pos;
                    self.release_capture_with(true, center).await;
                }
                self.captures.remove(h);
                self.capture.destroy(h);
            }
            CaptureRequest::SetIncomingEntered(h, entered) => {
                self.captures.set_incoming_entered(h, entered);
            }
            CaptureRequest::SetReleaseBind(bind) => self.release_bind = bind,
        }
    }

    async fn handle_response(&mut self, handle: CaptureHandle, event: ProtoEvent) {
        // we only care about events coming from the client we are currently connected to
        if self.active_client != Some(handle) {
            return;
        }

        // only `Leave` is relevant
        if let ProtoEvent::Leave { serial, center } = event {
            // older versions always send 0
            if serial == 0 || serial == self.serial {
                let center_pos = center.then(|| self.captures.get_pos(handle));
                log::info!("releasing capture: left remote client device region");
                self.release_capture_with(true, center_pos).await;
            } else {
                // refers to an earlier entry => `Enter` got lost or did not arrive yet
                log::debug!("client {handle} does not know that it was entered");
                self.send(self.enter_event(handle), handle).await;
            }
        }
    }

    fn enter_event(&self, handle: CaptureHandle) -> ProtoEvent {
        ProtoEvent::Enter {
            position: to_proto_pos(self.captures.get_pos(handle).opposite()),
            serial: self.serial,
            center: self.ipc_active_pos.is_some(),
        }
    }

    async fn handle_capture_event(&mut self, handle: CaptureHandle, event: CaptureEvent) {
        log::trace!("({handle}): {event:?}");

        if self.capture.keys_pressed(&self.release_bind) {
            log::info!("releasing capture: release-bind pressed");
            let center = self.ipc_active_pos;
            return self.release_capture_with(true, center).await;
        }

        let mut is_ipc_begin = false;
        if event == CaptureEvent::Begin {
            let pos = self.captures.get_pos(handle);
            is_ipc_begin = self.ipc_begin.take_begin(
                handle,
                pos,
                Instant::now(),
                self.captures.handles_at(pos),
            );
            self.send_event(ICaptureEvent::CaptureBegin {
                handle,
                center: is_ipc_begin,
            });
            // already released, e.g. by another capture at this position
            if !self.capture.is_active() {
                return;
            }
        }

        // enter only capture (for incoming connections)
        if self.captures.get_type(handle) == CaptureType::EnterOnly {
            if event == CaptureEvent::Begin
                && self.captures.begin_action(handle) == BeginAction::Release
            {
                if self
                    .captures
                    .has_entered_incoming_at(self.captures.get_pos(handle))
                {
                    log::info!("releasing capture: returning control to incoming peer");
                } else {
                    log::info!("releasing capture: no active client at this position");
                }
                self.capture.release();
            }
            // we dont care about events from incoming handles except for releasing the capture
            return;
        }

        match event {
            CaptureEvent::Begin => {
                if self.captures.begin_action(handle) == BeginAction::Release {
                    log::info!("releasing capture: returning control to incoming peer");
                    self.capture.release();
                    return;
                }
                self.serial += 1;
                self.ipc_active_pos = is_ipc_begin.then(|| self.captures.get_pos(handle));
                // activated a new client
                if self.send(self.enter_event(handle), handle).await
                    && self.active_client.replace(handle) != Some(handle)
                {
                    self.send_event(ICaptureEvent::ClientEntered(handle));
                }
            }
            CaptureEvent::Input(e) => {
                self.send(ProtoEvent::Input(e), handle).await;
            }
            CaptureEvent::End => {
                log::info!("releasing capture: no longer capturing");
                self.release_capture_with(true, None).await;
            }
        }
    }

    /// Releases the capture and returns `false` if the client can not be reached.
    async fn send(&mut self, event: ProtoEvent, handle: CaptureHandle) -> bool {
        let result = self.conn.send(event, handle).await;
        if let Err(e) = &result {
            const DUR: Duration = Duration::from_millis(500);
            debounce!(PREV_LOG, DUR, log::warn!("releasing capture: {e}"));
            // Funnel through release_capture so the leave_hook
            // fires and active_client is cleared (without this the
            // active_client field would stay stale until the next
            // Begin from a different handle). The send just failed, so
            // skip the key-up/Leave messages: they fail the same way and
            // each logs a warning on every edge crossing.
            let center = self.ipc_active_pos;
            self.release_capture_with(false, center).await;
        }
        result.is_ok()
    }

    async fn release_capture(&mut self) {
        self.release_capture_with(true, None).await
    }

    async fn release_capture_with(&mut self, notify_peer: bool, center: Option<Position>) {
        self.ipc_begin.clear();
        self.ipc_active_pos = None;
        // If we have an active client, notify them we're leaving
        if let Some(handle) = self.active_client.take() {
            // Surface the leave to the service layer so it can fire
            // the per-client leave_hook. Sent before the network
            // teardown below so we never race against the peer
            // disappearing.
            self.send_event(ICaptureEvent::ClientLeft(handle));
            if !notify_peer {
                self.capture.take_pressed_keys();
                self.release_local_capture(center);
                return;
            }
            // Synthesize key-up events for every key still held in the
            // capture's pressed_keys set BEFORE sending Leave. Without
            // this, pressing the release-bind chord (typically all four
            // modifiers) leaves the peer with phantom held modifiers:
            // the down events were forwarded while capture was active,
            // but the matching up events arrive after the local tap
            // flips to passthrough and never reach the peer. The peer
            // then runs every subsequent keystroke through those held
            // mods until its watchdog times out (1+ s) or our Leave
            // arrives — and Leave can be lost over UDP/DTLS.
            for key in self.capture.take_pressed_keys() {
                let key_up = ProtoEvent::Input(Event::Keyboard(KeyboardEvent::Key {
                    time: 0,
                    key: key as u32,
                    state: 0,
                }));
                if let Err(e) = self.conn.send(key_up, handle).await {
                    log::warn!("failed to send key-up to client {handle}: {e}");
                }
            }
            // Reset the modifier mask too. The peer's input-emulation
            // layer keeps a separate XKB-style modifier state that's
            // updated by KeyboardEvent::Modifiers, distinct from the
            // pressed_keys set drained above. Without this, an
            // already-locked CapsLock would survive the release.
            let mods_zero = ProtoEvent::Input(Event::Keyboard(KeyboardEvent::Modifiers {
                depressed: 0,
                latched: 0,
                locked: 0,
                group: 0,
            }));
            if let Err(e) = self.conn.send(mods_zero, handle).await {
                log::warn!("failed to reset modifiers on client {handle}: {e}");
            }

            log::info!("sending Leave event to client {handle}");
            if let Err(e) = self
                .conn
                .send(
                    ProtoEvent::Leave {
                        serial: self.serial,
                        center: false,
                    },
                    handle,
                )
                .await
            {
                log::warn!("failed to send Leave to client {handle}: {e}");
            }
        }
        self.release_local_capture(center);
    }

    fn release_local_capture(&mut self, center: Option<Position>) {
        if let Some(pos) = center {
            self.capture.release_and_center(pos);
        } else {
            self.capture.release();
        }
    }
}

thread_local! {
    static PREV_LOG: Cell<Option<Instant>> = const { Cell::new(None) };
}

fn to_capture_pos(pos: lan_mouse_ipc::Position) -> input_capture::Position {
    match pos {
        lan_mouse_ipc::Position::Left => input_capture::Position::Left,
        lan_mouse_ipc::Position::Right => input_capture::Position::Right,
        lan_mouse_ipc::Position::Top => input_capture::Position::Top,
        lan_mouse_ipc::Position::Bottom => input_capture::Position::Bottom,
    }
}

fn to_proto_pos(pos: input_capture::Position) -> lan_mouse_proto::Position {
    match pos {
        input_capture::Position::Left => lan_mouse_proto::Position::Left,
        input_capture::Position::Right => lan_mouse_proto::Position::Right,
        input_capture::Position::Top => lan_mouse_proto::Position::Top,
        input_capture::Position::Bottom => lan_mouse_proto::Position::Bottom,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ipc_tracker_consumes_single_handle() {
        let now = Instant::now();
        let mut tracker = IpcTracker::default();
        tracker.arm(Position::Right, now);

        assert!(tracker.take_begin(1, Position::Right, now, [1].into_iter()));
        assert!(!tracker.take_begin(1, Position::Right, now, [1].into_iter()));
    }

    #[test]
    fn ipc_tracker_fans_out_to_sibling_handles_in_either_order() {
        let now = Instant::now();
        for order in [[1, 2], [2, 1]] {
            let mut tracker = IpcTracker::default();
            tracker.arm(Position::Left, now);

            assert!(tracker.take_begin(order[0], Position::Left, now, order.into_iter()));
            assert!(tracker.take_begin(order[1], Position::Left, now, order.into_iter()));
            assert!(!tracker.take_begin(order[0], Position::Left, now, order.into_iter()));
        }
    }

    #[test]
    fn ipc_tracker_rejects_wrong_edge_timeout_and_repeated_handle() {
        let now = Instant::now();
        let mut tracker = IpcTracker::default();

        tracker.arm(Position::Left, now);
        assert!(!tracker.take_begin(1, Position::Right, now, [1].into_iter()));
        assert!(!tracker.take_begin(1, Position::Left, now, [1].into_iter()));

        tracker.arm(Position::Left, now);
        assert!(!tracker.take_begin(1, Position::Left, now + IPC_ENTER_TIMEOUT, [1].into_iter()));

        tracker.arm(Position::Left, now);
        assert!(tracker.take_begin(1, Position::Left, now, [1, 2].into_iter()));
        assert!(!tracker.take_begin(1, Position::Left, now, [1, 2].into_iter()));
        assert!(!tracker.take_begin(2, Position::Left, now, [1, 2].into_iter()));
    }

    #[test]
    fn bidirectional_return_releases_default_first_order() {
        let mut captures = Captures::default();
        captures.add(0, Position::Right, CaptureType::Default);
        captures.add(10, Position::Right, CaptureType::EnterOnly);

        assert_eq!(captures.begin_action(0), BeginAction::Release);
        assert_eq!(captures.begin_action(10), BeginAction::Release);
    }

    #[test]
    fn bidirectional_return_releases_incoming_first_order() {
        let mut captures = Captures::default();
        captures.add(10, Position::Right, CaptureType::EnterOnly);
        captures.add(0, Position::Right, CaptureType::Default);

        assert_eq!(captures.begin_action(10), BeginAction::Release);
        assert_eq!(captures.begin_action(0), BeginAction::Release);
    }

    #[test]
    fn bidirectional_outbound_entry_works_after_incoming_leaves() {
        let mut captures = Captures::default();
        captures.add(0, Position::Right, CaptureType::Default);
        captures.add(10, Position::Right, CaptureType::EnterOnly);
        captures.set_incoming_entered(10, false);

        assert_eq!(captures.begin_action(0), BeginAction::EnterClient);
        assert_eq!(captures.begin_action(10), BeginAction::Ignore);
    }

    #[test]
    fn one_way_incoming_always_releases_without_default() {
        let mut captures = Captures::default();
        captures.add(10, Position::Right, CaptureType::EnterOnly);

        assert_eq!(captures.begin_action(10), BeginAction::Release);
        captures.set_incoming_entered(10, false);
        assert_eq!(captures.begin_action(10), BeginAction::Release);
    }

    #[test]
    fn multiple_incoming_handles_release_while_any_is_entered() {
        let mut captures = Captures::default();
        captures.add(0, Position::Right, CaptureType::Default);
        captures.add(10, Position::Right, CaptureType::EnterOnly);
        captures.add(11, Position::Right, CaptureType::EnterOnly);
        captures.set_incoming_entered(10, false);

        assert_eq!(captures.begin_action(0), BeginAction::Release);
        assert_eq!(captures.begin_action(10), BeginAction::Release);
        assert_eq!(captures.begin_action(11), BeginAction::Release);

        captures.set_incoming_entered(11, false);
        assert_eq!(captures.begin_action(0), BeginAction::EnterClient);
        assert_eq!(captures.begin_action(10), BeginAction::Ignore);
        assert_eq!(captures.begin_action(11), BeginAction::Ignore);
    }

    #[test]
    fn removing_entered_incoming_restores_outbound_entry() {
        let mut captures = Captures::default();
        captures.add(0, Position::Right, CaptureType::Default);
        captures.add(10, Position::Right, CaptureType::EnterOnly);

        assert_eq!(captures.begin_action(0), BeginAction::Release);
        captures.remove(10);
        assert_eq!(captures.begin_action(0), BeginAction::EnterClient);
    }
}
