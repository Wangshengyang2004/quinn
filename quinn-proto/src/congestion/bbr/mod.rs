use std::any::Any;
use std::fmt::Debug;
use std::sync::Arc;

use rand::{RngExt, SeedableRng};
use rand_pcg::Pcg32;

use crate::congestion::ControllerMetrics;
use crate::congestion::bbr::bw_estimation::{BandwidthEstimation, PacketSendState};
use crate::connection::RttEstimator;
use crate::{Duration, Instant};

use super::{BASE_DATAGRAM_SIZE, Controller, ControllerFactory};

mod bw_estimation;
mod min_max;

/// Experimental! Use at your own risk.
///
/// Aims for reduced buffer bloat and improved performance over high bandwidth-delay product networks.
/// Based on google's quiche implementation <https://source.chromium.org/chromium/chromium/src/+/master:net/third_party/quiche/src/quic/core/congestion_control/bbr_sender.cc>
/// of BBR <https://datatracker.ietf.org/doc/html/draft-cardwell-iccrg-bbr-congestion-control>.
/// More discussion and links at <https://groups.google.com/g/bbr-dev>.
#[derive(Debug, Clone)]
pub struct Bbr {
    config: Arc<BbrConfig>,
    current_mtu: u64,
    max_bandwidth: BandwidthEstimation,
    mode: Mode,
    loss_state: LossState,
    recovery_state: RecoveryState,
    recovery_window: u64,
    is_at_full_bandwidth: bool,
    pacing_gain: f32,
    high_gain: f32,
    drain_gain: f32,
    cwnd_gain: f32,
    high_cwnd_gain: f32,
    last_cycle_start: Option<Instant>,
    current_cycle_offset: u8,
    init_cwnd: u64,
    min_cwnd: u64,
    prior_in_flight: u64,
    exit_probe_rtt_at: Option<Instant>,
    probe_rtt_round_passed: bool,
    min_rtt_timestamp: Option<Instant>,
    min_rtt: Duration,
    event_min_rtt: Option<Duration>,
    exiting_quiescence: bool,
    pacing_rate: u64,
    max_acked_packet_number: u64,
    max_sent_packet_number: u64,
    end_recovery_at_packet_number: u64,
    cwnd: u64,
    current_round_trip_end_packet_number: u64,
    round_count: u64,
    bw_at_last_round: u64,
    round_wo_bw_gain: u64,
    ack_aggregation: AckAggregationState,
    detect_overshooting: bool,
    bytes_lost_while_detecting_overshooting: u64,
    bytes_lost_multiplier_while_detecting_overshooting: u8,
    last_sample_is_app_limited: bool,
    loss_events_in_round: u64,
    bytes_lost_in_round: u64,
    excessive_loss_in_last_round: bool,
    random_number_generator: Pcg32,
}

impl Bbr {
    #[cfg(test)]
    pub(crate) fn retained_packet_count(&self) -> usize {
        self.max_bandwidth.retained_packet_count()
    }

    #[cfg(test)]
    pub(crate) fn reached_full_bandwidth(&self) -> bool {
        self.is_at_full_bandwidth
    }

    #[cfg(test)]
    pub(crate) fn bandwidth_estimate(&self) -> u64 {
        self.max_bandwidth.get_estimate()
    }

    /// Construct a state using the given `config` and current time `now`
    pub fn new(config: Arc<BbrConfig>, current_mtu: u16) -> Self {
        let initial_window = config.initial_window_for_mtu(current_mtu.into());
        let high_gain = config.high_gain;
        let high_cwnd_gain = config.high_cwnd_gain;
        let detect_overshooting = config.detect_overshooting;
        let bytes_lost_multiplier_while_detecting_overshooting =
            config.bytes_lost_multiplier_while_detecting_overshooting;
        let ack_aggregation = AckAggregationState::new(
            if config.enable_overestimate_avoidance {
                2.0
            } else {
                1.0
            },
            config.reduce_extra_acked_on_bandwidth_increase,
        );
        let mut max_bandwidth = BandwidthEstimation::default();
        if config.enable_overestimate_avoidance {
            max_bandwidth.enable_overestimate_avoidance();
        }
        Self {
            config,
            current_mtu: current_mtu as u64,
            max_bandwidth,
            mode: Mode::Startup,
            loss_state: Default::default(),
            recovery_state: RecoveryState::NotInRecovery,
            recovery_window: 0,
            is_at_full_bandwidth: false,
            pacing_gain: high_gain,
            high_gain,
            drain_gain: 1.0 / high_gain,
            cwnd_gain: high_cwnd_gain,
            high_cwnd_gain,
            last_cycle_start: None,
            current_cycle_offset: 0,
            init_cwnd: initial_window,
            min_cwnd: calculate_min_window(current_mtu as u64),
            prior_in_flight: 0,
            exit_probe_rtt_at: None,
            probe_rtt_round_passed: false,
            min_rtt_timestamp: None,
            min_rtt: Default::default(),
            event_min_rtt: None,
            exiting_quiescence: false,
            pacing_rate: 0,
            max_acked_packet_number: 0,
            max_sent_packet_number: 0,
            end_recovery_at_packet_number: 0,
            cwnd: initial_window,
            current_round_trip_end_packet_number: 0,
            round_count: 0,
            bw_at_last_round: 0,
            round_wo_bw_gain: 0,
            ack_aggregation,
            detect_overshooting,
            bytes_lost_while_detecting_overshooting: 0,
            bytes_lost_multiplier_while_detecting_overshooting,
            last_sample_is_app_limited: false,
            loss_events_in_round: 0,
            bytes_lost_in_round: 0,
            excessive_loss_in_last_round: false,
            random_number_generator: Pcg32::from_rng(&mut rand::rng()),
        }
    }

    fn enter_startup_mode(&mut self) {
        self.mode = Mode::Startup;
        self.pacing_gain = self.high_gain;
        self.cwnd_gain = self.high_cwnd_gain;
    }

    fn enter_probe_bandwidth_mode(&mut self, now: Instant) {
        self.mode = Mode::ProbeBw;
        self.cwnd_gain = self.config.congestion_window_gain;
        self.last_cycle_start = Some(now);
        // Pick a random offset for the gain cycle out of {0, 2..7} range. 1 is
        // excluded because in that case increased gain and decreased gain would not
        // follow each other.
        let mut rand_index = self
            .random_number_generator
            .random_range(0..K_PACING_GAIN.len() as u8 - 1);
        if rand_index >= 1 {
            rand_index += 1;
        }
        self.current_cycle_offset = rand_index;
        self.pacing_gain = K_PACING_GAIN[rand_index as usize];
    }

    fn update_recovery_state(&mut self, is_round_start: bool) {
        // quic-go disables recovery during STARTUP. Loss-based STARTUP exit is handled separately
        // after enough loss events have accumulated in a round.
        if !self.is_at_full_bandwidth {
            return;
        }

        // Exit recovery when there are no losses for a round.
        if self.loss_state.has_losses() {
            self.end_recovery_at_packet_number = self.max_sent_packet_number;
        }
        match self.recovery_state {
            // Enter conservation on the first loss.
            RecoveryState::NotInRecovery if self.loss_state.has_losses() => {
                self.recovery_state = RecoveryState::Conservation;
                // This will cause the |recovery_window| to be set to the
                // correct value in CalculateRecoveryWindow().
                self.recovery_window = 0;
                // Since the conservation phase is meant to be lasting for a whole
                // round, extend the current round as if it were started right now.
                self.current_round_trip_end_packet_number = self.max_sent_packet_number;
            }
            RecoveryState::Growth | RecoveryState::Conservation => {
                if self.recovery_state == RecoveryState::Conservation && is_round_start {
                    self.recovery_state = RecoveryState::Growth;
                }
                // Exit recovery if appropriate.
                if !self.loss_state.has_losses()
                    && self.max_acked_packet_number > self.end_recovery_at_packet_number
                {
                    self.recovery_state = RecoveryState::NotInRecovery;
                }
            }
            _ => {}
        }
    }

    fn update_gain_cycle_phase(&mut self, now: Instant, in_flight: u64) {
        // In most cases, the cycle is advanced after an RTT passes.
        let mut should_advance_gain_cycling = self
            .last_cycle_start
            .map(|last_cycle_start| now.duration_since(last_cycle_start) > self.min_rtt)
            .unwrap_or(false);
        // If the pacing gain is above 1.0, the connection is trying to probe the
        // bandwidth by increasing the number of bytes in flight to at least
        // pacing_gain * BDP.  Make sure that it actually reaches the target, as
        // long as there are no losses suggesting that the buffers are not able to
        // hold that much.
        if self.pacing_gain > 1.0
            && !self.loss_state.has_losses()
            && self.prior_in_flight < self.get_target_cwnd(self.pacing_gain)
        {
            should_advance_gain_cycling = false;
        }

        // If pacing gain is below 1.0, the connection is trying to drain the extra
        // queue which could have been incurred by probing prior to it.  If the
        // number of bytes in flight falls down to the estimated BDP value earlier,
        // conclude that the queue has been successfully drained and exit this cycle
        // early.
        if self.pacing_gain < 1.0 && in_flight <= self.get_target_cwnd(1.0) {
            should_advance_gain_cycling = true;
        }

        if should_advance_gain_cycling {
            self.current_cycle_offset = (self.current_cycle_offset + 1) % K_PACING_GAIN.len() as u8;
            self.last_cycle_start = Some(now);
            // Stay in low gain mode until the target BDP is hit.  Low gain mode
            // will be exited immediately when the target BDP is achieved.
            if self.config.drain_to_target
                && self.pacing_gain < 1.0
                && (K_PACING_GAIN[self.current_cycle_offset as usize] - 1.0).abs() < f32::EPSILON
                && in_flight > self.get_target_cwnd(1.0)
            {
                return;
            }
            self.pacing_gain = K_PACING_GAIN[self.current_cycle_offset as usize];
        }
    }

    fn maybe_exit_startup_or_drain(&mut self, now: Instant, in_flight: u64) {
        if self.mode == Mode::Startup && self.is_at_full_bandwidth {
            self.mode = Mode::Drain;
            self.pacing_gain = self.drain_gain;
            self.cwnd_gain = self.high_cwnd_gain;
        }
        if self.mode == Mode::Drain && in_flight <= self.get_target_cwnd(1.0) {
            self.enter_probe_bandwidth_mode(now);
        }
    }

    fn update_min_rtt(&mut self, now: Instant, sample: Duration) -> bool {
        // Hysteria expires the recent packet RTT minimum, not the connection's
        // lifetime minimum. A first sample initializes the clock without a probe.
        let expired = self
            .min_rtt_timestamp
            .is_some_and(|last| now.saturating_duration_since(last) > Duration::from_secs(10));
        if expired || self.min_rtt.is_zero() || sample < self.min_rtt {
            self.min_rtt = sample;
            self.min_rtt_timestamp = Some(now);
        }
        expired
    }

    fn maybe_enter_or_exit_probe_rtt(
        &mut self,
        now: Instant,
        is_round_start: bool,
        bytes_in_flight: u64,
        min_rtt_expired: bool,
    ) {
        if min_rtt_expired && !self.exiting_quiescence && self.mode != Mode::ProbeRtt {
            self.mode = Mode::ProbeRtt;
            self.pacing_gain = 1.0;
            // Do not decide on the time to exit ProbeRtt until the
            // |bytes_in_flight| is at the target small value.
            self.exit_probe_rtt_at = None;
        }

        if self.mode == Mode::ProbeRtt {
            // This deliberate drain must not age out the bandwidth estimate.
            self.max_bandwidth
                .on_app_limited(self.max_sent_packet_number);
            match self.exit_probe_rtt_at {
                None => {
                    // If the window has reached the appropriate size, schedule exiting
                    // ProbeRtt.  The CWND during ProbeRtt is
                    // kMinimumCongestionWindow, but we allow an extra packet since QUIC
                    // checks CWND before sending a packet.
                    if bytes_in_flight < self.get_probe_rtt_cwnd().saturating_add(self.current_mtu)
                    {
                        const K_PROBE_RTT_TIME: Duration = Duration::from_millis(200);
                        self.exit_probe_rtt_at = Some(now + K_PROBE_RTT_TIME);
                        self.probe_rtt_round_passed = false;
                    }
                }
                Some(exit_time) => {
                    self.probe_rtt_round_passed |= is_round_start;
                    if self.probe_rtt_round_passed && now >= exit_time {
                        self.min_rtt_timestamp = Some(now);
                        if !self.is_at_full_bandwidth {
                            self.enter_startup_mode();
                        } else {
                            self.enter_probe_bandwidth_mode(now);
                        }
                    }
                }
            }
        }

        self.exiting_quiescence = false;
    }

    fn get_target_cwnd(&self, gain: f32) -> u64 {
        let bw = self.max_bandwidth.get_estimate();
        let bdp = self.min_rtt.as_micros().saturating_mul(u128::from(bw));
        let bdpf = bdp as f64;
        let cwnd = ((gain as f64 * bdpf) / 1_000_000f64) as u64;
        // BDP estimate will be zero if no bandwidth samples are available yet.
        if cwnd == 0 {
            return self.init_cwnd;
        }
        cwnd.max(self.min_cwnd)
    }

    fn get_probe_rtt_cwnd(&self) -> u64 {
        const K_MODERATE_PROBE_RTT_MULTIPLIER: f32 = 0.75;
        if PROBE_RTT_BASED_ON_BDP {
            return self
                .get_target_cwnd(K_MODERATE_PROBE_RTT_MULTIPLIER)
                .min(self.max_window());
        }
        self.min_cwnd
    }

    fn calculate_pacing_rate(&mut self) {
        let bw = self.max_bandwidth.get_estimate();
        if bw == 0 {
            return;
        }
        let target_rate = (bw as f64 * self.pacing_gain as f64) as u64;
        if self.is_at_full_bandwidth {
            self.pacing_rate = target_rate;
            return;
        }

        // Pace at the rate of initial_window / RTT as soon as RTT measurements are
        // available.
        if self.pacing_rate == 0 && self.min_rtt.as_nanos() != 0 {
            self.pacing_rate =
                BandwidthEstimation::bw_from_delta(self.init_cwnd, self.min_rtt).unwrap();
            return;
        }

        if self.detect_overshooting {
            self.bytes_lost_while_detecting_overshooting = self
                .bytes_lost_while_detecting_overshooting
                .saturating_add(self.loss_state.lost_bytes);
            let loss_proves_overshoot = self
                .bytes_lost_while_detecting_overshooting
                .saturating_mul(u64::from(
                    self.bytes_lost_multiplier_while_detecting_overshooting,
                ))
                > self.init_cwnd;
            if self.pacing_rate > target_rate
                && self.bytes_lost_while_detecting_overshooting > 0
                && (self.max_bandwidth.has_non_app_limited_sample() || loss_proves_overshoot)
            {
                let minimum_rate =
                    BandwidthEstimation::bw_from_delta(self.init_cwnd, self.min_rtt).unwrap_or(0);
                self.pacing_rate = target_rate.max(minimum_rate);
                self.bytes_lost_while_detecting_overshooting = 0;
                self.detect_overshooting = false;
            }
        }

        // Do not decrease the pacing rate during startup.
        if self.pacing_rate < target_rate {
            self.pacing_rate = target_rate;
        }
    }

    fn calculate_cwnd(&mut self, bytes_acked: u64, excess_acked: u64) {
        if self.mode == Mode::ProbeRtt {
            return;
        }
        let mut target_window = self.get_target_cwnd(self.cwnd_gain);
        // Like Linux BBR (bbr_extra_acked_max_us), allow at most 100 ms of the
        // bandwidth estimate for ACK aggregation. Otherwise one long ACK stall
        // keeps the window that many seconds of data above the BDP while the
        // filter retains it.
        let max_aggregation = (u128::from(self.max_bandwidth.get_estimate())
            * K_MAX_ACK_AGGREGATION.as_micros()
            / 1_000_000) as u64;
        if self.is_at_full_bandwidth {
            // Add the max recently measured ack aggregation to CWND.
            target_window = target_window.saturating_add(
                self.ack_aggregation
                    .max_ack_height
                    .get()
                    .min(max_aggregation),
            );
        } else if self.config.enable_ack_aggregation_during_startup {
            // Add the most recent excess acked.  Because CWND never decreases in
            // STARTUP, this will automatically create a very localized max filter.
            target_window = target_window.saturating_add(excess_acked.min(max_aggregation));
        }
        // Instead of immediately setting the target CWND as the new one, BBR grows
        // the CWND towards |target_window| by only increasing it |bytes_acked| at a
        // time.
        if self.is_at_full_bandwidth {
            self.cwnd = target_window.min(self.cwnd.saturating_add(bytes_acked));
        } else if (self.cwnd < target_window)
            || (self.max_bandwidth.total_bytes_acked() < self.init_cwnd)
        {
            // If the connection is not yet out of startup phase, do not decrease
            // the window.
            self.cwnd = self.cwnd.saturating_add(bytes_acked);
        }

        // Enforce the limits on the congestion window.
        self.cwnd = self.cwnd.clamp(self.min_cwnd, self.max_window());
    }

    fn max_window(&self) -> u64 {
        self.config.max_window_for_mtu(self.current_mtu)
    }

    fn calculate_recovery_window(&mut self, bytes_acked: u64, bytes_lost: u64, in_flight: u64) {
        if !self.recovery_state.in_recovery() {
            return;
        }
        // Set up the initial recovery window.
        if self.recovery_window == 0 {
            self.recovery_window = self.min_cwnd.max(in_flight + bytes_acked);
            return;
        }

        // Remove losses from the recovery window, while accounting for a potential
        // integer underflow.
        if self.recovery_window >= bytes_lost {
            self.recovery_window -= bytes_lost;
        } else {
            // k_max_segment_size = current_mtu
            self.recovery_window = self.current_mtu;
        }
        // In CONSERVATION mode, just subtracting losses is sufficient.  In GROWTH,
        // release additional |bytes_acked| to achieve a slow-start-like behavior.
        if self.recovery_state == RecoveryState::Growth {
            self.recovery_window += bytes_acked;
        }

        // Sanity checks.  Ensure that we always allow to send at least an MSS or
        // |bytes_acked| in response, whichever is larger.
        self.recovery_window = self
            .recovery_window
            .max(in_flight + bytes_acked)
            .max(self.min_cwnd);
    }

    /// <https://datatracker.ietf.org/doc/html/draft-cardwell-iccrg-bbr-congestion-control#section-4.3.2.2>
    fn check_if_full_bw_reached(
        &mut self,
        send_state: Option<PacketSendState>,
        sample_rtt: Option<Duration>,
    ) {
        // Only loss can end STARTUP in an application-limited round.
        if self.last_sample_is_app_limited {
            if self.should_exit_startup_due_to_loss(send_state) {
                self.is_at_full_bandwidth = true;
            }
            return;
        }
        let target = (self.bw_at_last_round as f64 * K_STARTUP_GROWTH_TARGET as f64) as u64;
        let bw = self.max_bandwidth.get_estimate();
        if bw >= target {
            self.bw_at_last_round = bw;
            self.round_wo_bw_gain = 0;
            if self.config.expire_ack_aggregation_in_startup {
                self.ack_aggregation
                    .max_ack_height
                    .reset(0, self.round_count);
            }
            return;
        }

        self.round_wo_bw_gain += 1;
        if self.round_wo_bw_gain >= u64::from(self.config.startup_rounds_without_growth)
            || (self.should_exit_startup_due_to_loss(send_state)
                && !self.can_probe_after_loss(sample_rtt))
        {
            self.is_at_full_bandwidth = true;
        }
    }

    // A loss burst can flatten the first bandwidth samples before the
    // sender has tested even its initial window. The four-packet minimum
    // can mask a smaller sample, so require a target above that floor.
    fn can_probe_after_loss(&self, sample_rtt: Option<Duration>) -> bool {
        if !self.config.allow_startup_loss_probe || self.round_wo_bw_gain != 1 {
            return false;
        }
        let bdp = self.get_target_cwnd(1.0);
        self.min_cwnd < bdp
            && bdp < self.init_cwnd
            && self.bytes_lost_in_round < bdp
            && sample_rtt.is_some_and(|sample| !self.queue_on_ack(sample))
    }

    fn queue_on_ack(&self, sample: Duration) -> bool {
        // More than one datagram of extra delay at the measured rate.
        let extra = sample.saturating_sub(self.min_rtt);
        BandwidthEstimation::bw_from_delta(self.current_mtu, extra)
            .is_some_and(|rate| rate < self.max_bandwidth.get_estimate())
    }

    fn should_exit_startup_due_to_loss(&self, send_state: Option<PacketSendState>) -> bool {
        const STARTUP_FULL_LOSS_COUNT: u64 = 8;
        const STARTUP_LOSS_THRESHOLD: f64 = 0.02;

        if self.loss_events_in_round < STARTUP_FULL_LOSS_COUNT {
            return false;
        }
        let Some(PacketSendState {
            bytes_in_flight: in_flight_at_send,
            app_limited,
        }) = send_state
        else {
            return false;
        };
        // Sparse replies can lose many packets before testing bulk capacity.
        // A full flight at send or at feedback still warrants a loss exit.
        if app_limited && in_flight_at_send.max(self.prior_in_flight) < self.init_cwnd {
            return false;
        }
        in_flight_at_send > 0
            && self.bytes_lost_in_round > (in_flight_at_send as f64 * STARTUP_LOSS_THRESHOLD) as u64
    }
}

impl Controller for Bbr {
    fn on_sent(
        &mut self,
        now: Instant,
        bytes: u64,
        last_packet_number: u64,
        bytes_in_flight_before: u64,
    ) {
        self.max_sent_packet_number = last_packet_number;
        if bytes_in_flight_before == 0 {
            self.exiting_quiescence = true;
        }
        self.max_bandwidth
            .on_sent(now, last_packet_number, bytes, bytes_in_flight_before);
    }

    fn on_begin_congestion_event(&mut self, prior_bytes_in_flight: u64) {
        self.prior_in_flight = prior_bytes_in_flight;
        // The in-flight heuristic is not trusted after a round that met the STARTUP
        // excessive-loss criterion; explicit transmit exhaustion still marks.
        if !self.excessive_loss_in_last_round && prior_bytes_in_flight < self.get_target_cwnd(1.0) {
            self.max_bandwidth
                .on_app_limited(self.max_sent_packet_number);
        }
    }

    fn on_app_limited(&mut self) {
        self.max_bandwidth
            .on_app_limited(self.max_sent_packet_number);
    }

    fn on_packet_discarded(&mut self, packet_number: u64) {
        self.max_bandwidth.on_packet_discarded(packet_number);
    }

    fn on_packet_lost(&mut self, packet_number: u64, _bytes: u64) {
        self.max_bandwidth.on_packet_lost(packet_number);
    }

    fn on_ack(
        &mut self,
        now: Instant,
        sent: Instant,
        packet_number: u64,
        _bytes: u64,
        _bytes_in_flight_at_send: u64,
        _app_limited: bool,
        _rtt: &RttEstimator,
    ) {
        if self.max_bandwidth.on_ack(now, packet_number).is_some() {
            let sample = now.saturating_duration_since(sent);
            if !sample.is_zero() {
                self.event_min_rtt = Some(self.event_min_rtt.map_or(sample, |old| old.min(sample)));
            }
        }
    }

    fn on_end_acks(
        &mut self,
        now: Instant,
        in_flight: u64,
        app_limited: bool,
        largest_packet_num_acked: Option<u64>,
    ) {
        let bytes_acked = self.max_bandwidth.bytes_acked_this_window();
        let sample_rtt = self.event_min_rtt.take();
        let min_rtt_expired = sample_rtt.is_some_and(|sample| self.update_min_rtt(now, sample));
        let send_state = self.max_bandwidth.last_event_packet_send_state();
        if let Some(state) = send_state {
            self.last_sample_is_app_limited = state.app_limited;
        }
        if let Some(largest_acked_packet) = largest_packet_num_acked {
            self.max_acked_packet_number = largest_acked_packet;
        }

        let mut is_round_start = false;
        if bytes_acked > 0 {
            is_round_start =
                self.max_acked_packet_number > self.current_round_trip_end_packet_number;
            if is_round_start {
                self.current_round_trip_end_packet_number = self.max_sent_packet_number;
                self.round_count += 1;
            }
        }

        self.max_bandwidth.update_estimate(self.round_count);
        let bandwidth_increased = self.max_bandwidth.estimate_increased_this_window();
        let excess_acked = self.ack_aggregation.update_ack_aggregation_bytes(
            bytes_acked,
            now,
            self.round_count,
            self.max_bandwidth.get_estimate(),
            bandwidth_increased,
        );
        self.max_bandwidth.end_acks(
            self.round_count,
            app_limited,
            bytes_acked > 0 && excess_acked == 0,
        );
        // Actual transmit exhaustion marks future sends through on_app_limited.
        // The cached ACK-time hint must not extend that marker past newer sends.

        // Match quic-go: only newly acknowledged congestion-controlled packets
        // advance recovery. A loss-only event still updates the existing window below.
        if largest_packet_num_acked.is_some() {
            self.update_recovery_state(is_round_start);
        }

        if self.mode == Mode::ProbeBw {
            self.update_gain_cycle_phase(now, in_flight);
        }

        // Only a deferred loss exit can leave STARTUP on the first
        // plateau with excessive loss. Stop as soon as ACKs show a queue,
        // even before the next round boundary.
        if !self.is_at_full_bandwidth
            && self.excessive_loss_in_last_round
            && self.round_wo_bw_gain == 1
            && sample_rtt.is_some_and(|sample| self.queue_on_ack(sample))
        {
            self.is_at_full_bandwidth = true;
        }

        if is_round_start && !self.is_at_full_bandwidth {
            self.check_if_full_bw_reached(send_state, sample_rtt);
        }

        self.maybe_exit_startup_or_drain(now, in_flight);

        self.maybe_enter_or_exit_probe_rtt(now, is_round_start, in_flight, min_rtt_expired);

        // After the model is updated, recalculate the pacing rate and congestion window.
        self.calculate_pacing_rate();
        self.calculate_cwnd(bytes_acked, excess_acked);
        self.calculate_recovery_window(bytes_acked, self.loss_state.lost_bytes, in_flight);

        self.loss_state.reset();
        if is_round_start {
            self.excessive_loss_in_last_round = self.should_exit_startup_due_to_loss(send_state);
            self.loss_events_in_round = 0;
            self.bytes_lost_in_round = 0;
        }
    }

    fn on_congestion_event(
        &mut self,
        _now: Instant,
        _sent: Instant,
        _is_persistent_congestion: bool,
        lost_bytes: u64,
        lost_packets: u64,
        _last_packet_number: Option<u64>,
        _last_packet_bytes_in_flight_at_send: Option<u64>,
    ) {
        self.loss_state.lost_bytes += lost_bytes;
        if lost_packets > 0 {
            self.loss_events_in_round += 1;
            self.bytes_lost_in_round += lost_bytes;
        }
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        let old_min = self.min_cwnd;
        let old_initial = self.init_cwnd;
        self.current_mtu = u64::from(new_mtu);
        self.min_cwnd = calculate_min_window(self.current_mtu);
        self.init_cwnd = self
            .config
            .initial_window_for_mtu(self.current_mtu)
            .max(self.min_cwnd);
        if self.config.initial_window_packets.is_some() {
            if self.cwnd == old_min {
                self.cwnd = self.min_cwnd;
            } else if self.cwnd == old_initial {
                self.cwnd = self.init_cwnd;
            }
        }
        self.cwnd = self.cwnd.clamp(self.min_cwnd, self.max_window());
        if self.config.max_window_packets.is_some() {
            self.recovery_window = self.recovery_window.clamp(self.min_cwnd, self.max_window());
        }
    }

    fn window(&self) -> u64 {
        if self.mode == Mode::ProbeRtt {
            return self.get_probe_rtt_cwnd();
        } else if self.recovery_state.in_recovery() && self.mode != Mode::Startup {
            return self.cwnd.min(self.recovery_window);
        }
        self.cwnd
    }

    fn metrics(&self) -> ControllerMetrics {
        ControllerMetrics {
            congestion_window: self.window(),
            ssthresh: None,
            pacing_rate: Some(self.pacing_rate.saturating_mul(8)),
        }
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(self.clone())
    }

    fn initial_window(&self) -> u64 {
        self.init_cwnd
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

/// Configuration for the [`Bbr`] congestion controller
#[derive(Debug, Clone)]
pub struct BbrConfig {
    initial_window: u64,
    initial_window_packets: Option<u64>,
    max_window_packets: Option<u64>,
    high_gain: f32,
    high_cwnd_gain: f32,
    congestion_window_gain: f32,
    startup_rounds_without_growth: u8,
    allow_startup_loss_probe: bool,
    drain_to_target: bool,
    enable_ack_aggregation_during_startup: bool,
    expire_ack_aggregation_in_startup: bool,
    detect_overshooting: bool,
    bytes_lost_multiplier_while_detecting_overshooting: u8,
    enable_overestimate_avoidance: bool,
    reduce_extra_acked_on_bandwidth_increase: bool,
}

impl BbrConfig {
    fn initial_window_for_mtu(&self, mtu: u64) -> u64 {
        self.initial_window_packets
            .map_or(self.initial_window, |n| n.saturating_mul(mtu))
            .min(self.max_window_for_mtu(mtu))
    }

    fn max_window_for_mtu(&self, mtu: u64) -> u64 {
        self.max_window_packets
            .map_or(u64::MAX, |n| n.saturating_mul(mtu))
    }

    /// Default limit on the amount of outstanding data in bytes.
    ///
    /// Recommended value: `min(10 * max_datagram_size, max(2 * max_datagram_size, 14720))`
    pub fn initial_window(&mut self, value: u64) -> &mut Self {
        self.initial_window = value;
        self.initial_window_packets = None;
        self
    }

    /// Size the initial window in datagrams and rescale it when the path MTU changes.
    pub fn initial_window_packets(&mut self, packets: u64) -> &mut Self {
        assert!(packets >= 4);
        self.initial_window_packets = Some(packets);
        self
    }

    /// Cap the congestion window in datagrams; the default has no explicit cap.
    pub fn max_window_packets(&mut self, packets: u64) -> &mut Self {
        assert!(packets >= 4);
        self.max_window_packets = Some(packets);
        self
    }

    /// Set the STARTUP pacing gain.
    pub fn high_gain(&mut self, value: f32) -> &mut Self {
        self.high_gain = value;
        self
    }

    /// Set the STARTUP congestion-window gain.
    pub fn high_cwnd_gain(&mut self, value: f32) -> &mut Self {
        self.high_cwnd_gain = value;
        self
    }

    /// Set the congestion-window gain used during PROBE_BW.
    pub fn congestion_window_gain(&mut self, value: f32) -> &mut Self {
        self.congestion_window_gain = value;
        self
    }

    /// Set the rounds without bandwidth growth before leaving STARTUP.
    pub fn startup_rounds_without_growth(&mut self, value: u8) -> &mut Self {
        self.startup_rounds_without_growth = value;
        self
    }

    /// Allow one more STARTUP round after loss on the first bandwidth
    /// plateau when the measured flight is small and no queue is visible.
    /// Disabled by default. The configured round limit still applies.
    pub fn allow_startup_loss_probe(&mut self, value: bool) -> &mut Self {
        self.allow_startup_loss_probe = value;
        self
    }

    /// Keep the low-gain PROBE_BW phase active until the queue drains to its target.
    pub fn drain_to_target(&mut self, value: bool) -> &mut Self {
        self.drain_to_target = value;
        self
    }

    /// Include ACK aggregation in the congestion window during STARTUP.
    pub fn enable_ack_aggregation_during_startup(&mut self, value: bool) -> &mut Self {
        self.enable_ack_aggregation_during_startup = value;
        self
    }

    /// Expire ACK aggregation measurements when bandwidth grows during STARTUP.
    pub fn expire_ack_aggregation_in_startup(&mut self, value: bool) -> &mut Self {
        self.expire_ack_aggregation_in_startup = value;
        self
    }

    /// Detect excessive startup pacing from loss and lower the rate to measured capacity.
    pub fn detect_overshooting(&mut self, value: bool) -> &mut Self {
        self.detect_overshooting = value;
        self
    }

    /// Multiplier applied to accumulated startup loss when confirming an overshoot.
    pub fn bytes_lost_multiplier_while_detecting_overshooting(&mut self, value: u8) -> &mut Self {
        self.bytes_lost_multiplier_while_detecting_overshooting = value;
        self
    }

    /// Anchor ACK-rate samples to prior aggregation epochs to avoid ACK-compression overestimates.
    pub fn enable_overestimate_avoidance(&mut self, value: bool) -> &mut Self {
        self.enable_overestimate_avoidance = value;
        self
    }

    /// Recalculate retained ACK-height samples when the bandwidth estimate rises.
    pub fn reduce_extra_acked_on_bandwidth_increase(&mut self, value: bool) -> &mut Self {
        self.reduce_extra_acked_on_bandwidth_increase = value;
        self
    }
}

impl Default for BbrConfig {
    fn default() -> Self {
        Self {
            initial_window: K_MAX_INITIAL_CONGESTION_WINDOW * BASE_DATAGRAM_SIZE,
            initial_window_packets: None,
            max_window_packets: None,
            high_gain: K_DEFAULT_HIGH_GAIN,
            high_cwnd_gain: K_DERIVED_HIGH_CWNDGAIN,
            congestion_window_gain: K_DERIVED_HIGH_CWNDGAIN,
            startup_rounds_without_growth: K_ROUND_TRIPS_WITHOUT_GROWTH_BEFORE_EXITING_STARTUP,
            allow_startup_loss_probe: false,
            drain_to_target: DRAIN_TO_TARGET,
            enable_ack_aggregation_during_startup: true,
            expire_ack_aggregation_in_startup: true,
            detect_overshooting: false,
            bytes_lost_multiplier_while_detecting_overshooting: 2,
            enable_overestimate_avoidance: false,
            reduce_extra_acked_on_bandwidth_increase: false,
        }
    }
}

impl ControllerFactory for BbrConfig {
    fn build(self: Arc<Self>, _now: Instant, current_mtu: u16) -> Box<dyn Controller> {
        Box::new(Bbr::new(self, current_mtu))
    }
}

#[derive(Debug, Copy, Clone)]
struct AckAggregationState {
    max_ack_height: AckHeightFilter,
    aggregation_epoch_start_time: Option<Instant>,
    aggregation_epoch_bytes: u64,
    bandwidth_threshold: f64,
    reduce_on_bandwidth_increase: bool,
}

impl AckAggregationState {
    fn new(bandwidth_threshold: f64, reduce_on_bandwidth_increase: bool) -> Self {
        Self {
            max_ack_height: AckHeightFilter::default(),
            aggregation_epoch_start_time: None,
            aggregation_epoch_bytes: 0,
            bandwidth_threshold,
            reduce_on_bandwidth_increase,
        }
    }

    fn update_ack_aggregation_bytes(
        &mut self,
        newly_acked_bytes: u64,
        now: Instant,
        round: u64,
        max_bandwidth: u64,
        bandwidth_increased: bool,
    ) -> u64 {
        if self.reduce_on_bandwidth_increase && bandwidth_increased {
            self.max_ack_height.recalculate(max_bandwidth);
        }

        // Compute how many bytes are expected to be delivered, assuming max
        // bandwidth is correct. The epoch stays open while idle, so saturate
        // if the product exceeds `u64::MAX`.
        let elapsed =
            now.saturating_duration_since(self.aggregation_epoch_start_time.unwrap_or(now));
        let expected_bytes_acked = u64::try_from(
            u128::from(max_bandwidth).saturating_mul(elapsed.as_micros()) / 1_000_000,
        )
        .unwrap_or(u64::MAX);

        // Reset the current aggregation epoch as soon as the ack arrival rate is
        // less than or equal to the max bandwidth.
        if self.aggregation_epoch_bytes
            <= (expected_bytes_acked as f64 * self.bandwidth_threshold) as u64
        {
            // Reset to start measuring a new aggregation epoch.
            self.aggregation_epoch_bytes = newly_acked_bytes;
            self.aggregation_epoch_start_time = Some(now);
            return 0;
        }

        // Compute how many extra bytes were delivered vs max bandwidth.
        // Include the bytes most recently acknowledged to account for stretch acks.
        self.aggregation_epoch_bytes += newly_acked_bytes;
        let diff = self.aggregation_epoch_bytes - expected_bytes_acked;
        self.max_ack_height.update(AckHeightEvent {
            extra_acked: diff,
            bytes_acked: self.aggregation_epoch_bytes,
            time_delta: now
                .saturating_duration_since(self.aggregation_epoch_start_time.unwrap_or(now)),
            round,
        });
        diff
    }
}

#[derive(Debug, Copy, Clone, Default)]
struct AckHeightEvent {
    extra_acked: u64,
    bytes_acked: u64,
    time_delta: Duration,
    round: u64,
}

#[derive(Debug, Copy, Clone)]
struct AckHeightFilter {
    window: u64,
    samples: [AckHeightEvent; 3],
}

impl AckHeightFilter {
    fn get(&self) -> u64 {
        self.samples[0].extra_acked
    }

    fn reset(&mut self, extra_acked: u64, round: u64) {
        self.samples.fill(AckHeightEvent {
            extra_acked,
            round,
            ..AckHeightEvent::default()
        });
    }

    fn update(&mut self, sample: AckHeightEvent) {
        if self.samples[0].extra_acked == 0
            || sample.extra_acked >= self.samples[0].extra_acked
            || sample.round - self.samples[2].round > self.window
        {
            self.samples.fill(sample);
            return;
        }

        if sample.extra_acked >= self.samples[1].extra_acked {
            self.samples[1] = sample;
            self.samples[2] = sample;
        } else if sample.extra_acked >= self.samples[2].extra_acked {
            self.samples[2] = sample;
        }
        self.update_subwindow(sample);
    }

    fn update_subwindow(&mut self, sample: AckHeightEvent) {
        let elapsed = sample.round - self.samples[0].round;
        if elapsed > self.window {
            self.samples[0] = self.samples[1];
            self.samples[1] = self.samples[2];
            self.samples[2] = sample;
            if sample.round - self.samples[0].round > self.window {
                self.samples[0] = self.samples[1];
                self.samples[1] = self.samples[2];
                self.samples[2] = sample;
            }
        } else if self.samples[1].round == self.samples[0].round && elapsed > self.window / 4 {
            self.samples[1] = sample;
            self.samples[2] = sample;
        } else if self.samples[2].round == self.samples[1].round && elapsed > self.window / 2 {
            self.samples[2] = sample;
        }
    }

    fn recalculate(&mut self, bandwidth: u64) {
        let samples = self.samples;
        self.samples.fill(AckHeightEvent::default());
        for mut sample in samples {
            let expected =
                bandwidth.saturating_mul(sample.time_delta.as_micros() as u64) / 1_000_000;
            if expected < sample.bytes_acked {
                sample.extra_acked = sample.bytes_acked - expected;
                self.update(sample);
            }
        }
    }
}

impl Default for AckHeightFilter {
    fn default() -> Self {
        Self {
            window: 10,
            samples: [AckHeightEvent::default(); 3],
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum Mode {
    // Startup phase of the connection.
    Startup,
    // After achieving the highest possible bandwidth during the startup, lower
    // the pacing rate in order to drain the queue.
    Drain,
    // Cruising mode.
    ProbeBw,
    // Temporarily slow down sending in order to empty the buffer and measure
    // the real minimum RTT.
    ProbeRtt,
}

// Indicates how the congestion control limits the amount of bytes in flight.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum RecoveryState {
    // Do not limit.
    NotInRecovery,
    // Allow an extra outstanding byte for each byte acknowledged.
    Conservation,
    // Allow two extra outstanding bytes for each byte acknowledged (slow
    // start).
    Growth,
}

impl RecoveryState {
    pub(super) fn in_recovery(&self) -> bool {
        !matches!(self, Self::NotInRecovery)
    }
}

#[derive(Debug, Clone, Default)]
struct LossState {
    lost_bytes: u64,
}

impl LossState {
    pub(super) fn reset(&mut self) {
        self.lost_bytes = 0;
    }

    pub(super) fn has_losses(&self) -> bool {
        self.lost_bytes != 0
    }
}

fn calculate_min_window(current_mtu: u64) -> u64 {
    4 * current_mtu
}

// The gain used for the STARTUP, equal to 2/ln(2).
const K_DEFAULT_HIGH_GAIN: f32 = 2.885;
// The newly derived CWND gain for STARTUP, 2.
const K_DERIVED_HIGH_CWNDGAIN: f32 = 2.0;
// The cycle of gains used during the ProbeBw stage.
const K_PACING_GAIN: [f32; 8] = [1.25, 0.75, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0];

const K_STARTUP_GROWTH_TARGET: f32 = 1.25;
const K_MAX_ACK_AGGREGATION: Duration = Duration::from_millis(100);
const K_ROUND_TRIPS_WITHOUT_GROWTH_BEFORE_EXITING_STARTUP: u8 = 3;

// Do not allow initial congestion window to be greater than 200 packets.
const K_MAX_INITIAL_CONGESTION_WINDOW: u64 = 200;

const PROBE_RTT_BASED_ON_BDP: bool = true;
const DRAIN_TO_TARGET: bool = true;

#[cfg(test)]
mod tests {

    #[test]
    fn packet_sized_windows_follow_mtu_and_obey_upper_bound() {
        let mut config = BbrConfig::default();
        config.initial_window_packets(32).max_window_packets(20_000);
        let mut bbr = Bbr::new(Arc::new(config), 1200);
        assert_eq!(bbr.window(), 38_400);
        bbr.on_mtu_update(1400);
        assert_eq!(bbr.init_cwnd, 44_800);
        assert_eq!(bbr.window(), 44_800);
        bbr.cwnd = 100_000_000;
        bbr.is_at_full_bandwidth = true;
        bbr.calculate_cwnd(0, 0);
        assert!(bbr.window() <= 28_000_000);
        bbr.cwnd = bbr.min_cwnd;
        bbr.on_mtu_update(1452);
        assert_eq!(bbr.window(), 4 * 1452);
        let mut capped = BbrConfig::default();
        capped.initial_window_packets(32).max_window_packets(8);
        let mut capped = Bbr::new(Arc::new(capped), 1200);
        assert_eq!(capped.window(), 8 * 1200);
        capped.on_mtu_update(1400);
        assert_eq!(capped.window(), 8 * 1400);
        // The byte-sized API preserves its existing behavior for ordinary Quinn callers.
        let mut ordinary = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        let initial = ordinary.init_cwnd;
        ordinary.on_mtu_update(1400);
        assert_eq!(ordinary.init_cwnd, initial);
    }
    use super::*;

    /// Emulates one round trip: `packets` packets of `packet_size` bytes are
    /// sent then acked one RTT later, sends and acks both spaced
    /// `spacing` apart. The send-time sampler also accounts for the first
    /// flight's RTT; spacing alone is not the delivered bandwidth.
    /// Closes the round with `on_end_acks` and
    /// returns the time after the last ack.
    fn run_round(
        bbr: &mut Bbr,
        rtt: &RttEstimator,
        now: Instant,
        pn: &mut u64,
        packets: u64,
        packet_size: u64,
        spacing: Duration,
        app_limited: bool,
    ) -> Instant {
        let first = *pn;
        let mut send_at = now;
        if app_limited {
            bbr.max_bandwidth.on_app_limited(first.saturating_sub(1));
        }
        for index in 0..packets {
            bbr.on_sent(send_at, packet_size, *pn, index * packet_size);
            *pn += 1;
            send_at += spacing;
        }
        let mut ack_at = now + Duration::from_millis(20);
        bbr.on_begin_congestion_event(packets * packet_size);
        for index in 0..packets {
            bbr.on_ack(
                ack_at,
                now,
                first + index,
                packet_size,
                (index + 1) * packet_size,
                app_limited,
                rtt,
            );
            ack_at += spacing;
        }
        bbr.on_end_acks(ack_at, 0, app_limited, Some(first + packets - 1));
        ack_at
    }

    // Hysteria 2.13.0's OnCongestionEventEx uses the send state of the
    // largest acknowledged packet for startup, independently of which packet
    // produced the largest delivery-rate sample in the same ACK event.
    fn mixed_ack_batch(reverse: bool) -> Bbr {
        let start = Instant::now();
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        let rtt = RttEstimator::new(Duration::from_millis(100));
        bbr.on_sent(start, 1200, 1, 0);
        bbr.max_bandwidth.on_app_limited(1);
        let small_sent = start + Duration::from_millis(99);
        bbr.on_sent(small_sent, 64, 2, 1200);
        let ack = start + Duration::from_millis(100);
        bbr.on_begin_congestion_event(1264);
        for pn in if reverse { [2, 1] } else { [1, 2] } {
            let (sent, bytes, inflight) = if pn == 1 {
                (start, 1200, 0)
            } else {
                (small_sent, 64, 1200)
            };
            bbr.on_ack(ack, sent, pn, bytes, inflight, false, &rtt);
        }
        // A preceding plateau makes this ACK event the startup-exit boundary.
        bbr.bw_at_last_round = bbr.max_bandwidth.get_estimate();
        bbr.round_wo_bw_gain = 2;
        bbr.on_end_acks(ack, 0, false, Some(2));
        bbr
    }

    fn probe_bw_event(previous_above_target: bool, current_above_target: bool) -> Bbr {
        let start = Instant::now();
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        let rtt = RttEstimator::new(Duration::from_millis(20));
        let mut pn = 1;
        let now = run_round(
            &mut bbr,
            &rtt,
            start,
            &mut pn,
            32,
            1200,
            Duration::from_micros(1),
            false,
        );
        let target = bbr.get_target_cwnd(1.25);
        let previous_flight = if previous_above_target { target * 4 } else { 0 };
        bbr.on_begin_congestion_event(previous_flight);
        bbr.on_end_acks(now, previous_flight, false, None);
        bbr.mode = Mode::ProbeBw;
        bbr.is_at_full_bandwidth = true;
        bbr.current_cycle_offset = 0;
        bbr.pacing_gain = 1.25;
        bbr.last_cycle_start = Some(now - bbr.min_rtt * 2);
        let current_flight = if current_above_target {
            target * 4
        } else {
            target / 2
        };
        assert!(
            current_flight > 1200,
            "previous_above_target={previous_above_target}, current_above_target={current_above_target}"
        );
        bbr.on_sent(now, 1200, pn, current_flight - 1200);
        bbr.on_begin_congestion_event(current_flight);
        let ack = now + Duration::from_millis(50);
        bbr.on_ack(ack, now, pn, 1200, current_flight - 1200, false, &rtt);
        bbr.on_end_acks(ack, current_flight - 1200, false, Some(pn));
        assert_eq!(
            bbr.mode,
            Mode::ProbeBw,
            "previous_above_target={previous_above_target}, current_above_target={current_above_target}"
        );
        bbr
    }

    #[test]
    fn probe_bw_uses_current_event_flight() {
        for (previous_above_target, current_above_target, expected_gain) in [
            (false, true, 0.75),
            (true, false, 1.25),
            (true, true, 0.75),
            (false, false, 1.25),
        ] {
            let bbr = probe_bw_event(previous_above_target, current_above_target);
            assert_eq!(
                bbr.pacing_gain, expected_gain,
                "previous_above_target={previous_above_target}, current_above_target={current_above_target}"
            );
        }
    }

    #[test]
    fn mixed_ack_batch_preserves_send_state_and_startup() {
        for reverse in [false, true] {
            let bbr = mixed_ack_batch(reverse);
            assert!(
                bbr.last_sample_is_app_limited,
                "reverse={reverse}: largest ACKed packet is app-limited although its rate sample is smaller"
            );
            assert!(
                !bbr.is_at_full_bandwidth,
                "reverse={reverse}: app-limited send state cannot prove a bandwidth plateau"
            );
            assert_eq!(bbr.mode, Mode::Startup, "reverse={reverse}");
        }
    }

    #[test]
    fn first_rtt_samples_both_source_states() {
        for app_limited in [false, true] {
            let start = Instant::now();
            let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
            let rtt = RttEstimator::new(Duration::from_millis(20));
            if app_limited {
                bbr.on_app_limited();
            }
            bbr.on_sent(start, 1200, 1, 0);
            bbr.on_begin_congestion_event(1200);
            let ack = start + Duration::from_millis(20);
            bbr.on_ack(ack, start, 1, 1200, 1200, app_limited, &rtt);
            assert_eq!(
                bbr.max_bandwidth
                    .last_event_packet_send_state()
                    .unwrap()
                    .app_limited,
                app_limited,
                "app_limited={app_limited}: fixture must mark the actual send sample"
            );
            bbr.on_end_acks(ack, 0, app_limited, Some(1));
            assert_eq!(
                bbr.min_rtt,
                Duration::from_millis(20),
                "app_limited={app_limited}"
            );
            assert_eq!(bbr.mode, Mode::Startup, "app_limited={app_limited}");
        }
    }

    #[test]
    fn upstream_expired_min_rtt_uses_current_packet_sample() {
        let start = Instant::now();
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        bbr.min_rtt = Duration::from_millis(8);
        bbr.min_rtt_timestamp = Some(start);
        let sent = start + Duration::from_secs(11);
        let ack = sent + Duration::from_millis(120);
        let lifetime_rtt = RttEstimator::new(Duration::from_millis(8));
        bbr.on_sent(sent - Duration::from_millis(1), 1200, 0, 0);
        bbr.on_sent(sent, 1200, 1, 1200);
        bbr.on_begin_congestion_event(2400);
        bbr.on_ack(ack, sent, 1, 1200, 2400, false, &lifetime_rtt);
        bbr.on_end_acks(ack, 1200, false, Some(1));
        assert_eq!(bbr.min_rtt, Duration::from_millis(120));
    }

    #[test]
    fn upstream_idle_resume_skips_expired_rtt_probe() {
        let start = Instant::now();
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        bbr.min_rtt = Duration::from_millis(20);
        bbr.min_rtt_timestamp = Some(start);
        let sent = start + Duration::from_secs(11);
        let ack = sent + Duration::from_millis(20);
        let rtt = RttEstimator::new(Duration::from_millis(20));
        bbr.on_sent(sent, 1200, 1, 0);
        bbr.on_begin_congestion_event(1200);
        bbr.on_ack(ack, sent, 1, 1200, 1200, false, &rtt);
        bbr.on_end_acks(ack, 0, false, Some(1));
        assert_eq!(bbr.mode, Mode::Startup);
    }

    #[test]
    fn upstream_probe_rtt_remembers_round_before_dwell_deadline() {
        let now = Instant::now();
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        bbr.mode = Mode::ProbeRtt;
        bbr.min_rtt = Duration::from_millis(20);
        bbr.min_rtt_timestamp = Some(now);
        bbr.maybe_enter_or_exit_probe_rtt(now, false, 0, false);
        bbr.maybe_enter_or_exit_probe_rtt(now + Duration::from_millis(20), true, 0, false);
        bbr.maybe_enter_or_exit_probe_rtt(now + Duration::from_millis(201), false, 0, false);
        assert_eq!(bbr.mode, Mode::Startup);
    }

    #[test]
    fn upstream_lower_rtt_sample_renews_expiry() {
        let now = Instant::now();
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        assert!(!bbr.update_min_rtt(now, Duration::from_millis(100)));
        assert!(!bbr.update_min_rtt(now + Duration::from_secs(5), Duration::from_millis(20)));
        assert!(!bbr.update_min_rtt(now + Duration::from_secs(11), Duration::from_millis(30)));
        assert_eq!(bbr.min_rtt, Duration::from_millis(20));
    }

    #[test]
    fn upstream_loss_only_event_does_not_start_rtt_probe() {
        let now = Instant::now();
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        bbr.update_min_rtt(now, Duration::from_millis(20));
        bbr.on_sent(now, 1200, 1, 0);
        bbr.exiting_quiescence = false;
        bbr.on_begin_congestion_event(1200);
        bbr.on_packet_lost(1, 1200);
        let event = now + Duration::from_secs(11);
        bbr.on_congestion_event(event, now, false, 1200, 1, Some(1), Some(1200));
        bbr.on_end_acks(event, 0, false, None);
        assert_eq!(bbr.mode, Mode::Startup);
        assert_eq!(bbr.min_rtt_timestamp, Some(now));
    }

    #[test]
    fn app_limited_startup_does_not_grow_cwnd_beyond_target_window() {
        let mut now = Instant::now();
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        // Seed the recent minimum; these tests exercise STARTUP window arithmetic.
        bbr.min_rtt_timestamp = Some(now);
        // Use the same RTT as the packet delivery model below.
        bbr.min_rtt = Duration::from_millis(20);
        let rtt = RttEstimator::new(Duration::from_millis(20));
        let mut pn = 0u64;

        // Seed a real bandwidth estimate: a few non-app-limited rounds whose
        // sample rate keeps growing >= 25%, so full-bandwidth detection never
        // fires and the connection legitimately stays in STARTUP.
        let mut spacing = Duration::from_micros(1000);
        for _ in 0..4 {
            now = run_round(&mut bbr, &rtt, now, &mut pn, 33, 1200, spacing, false);
            spacing /= 2;
        }
        assert_eq!(bbr.mode, Mode::Startup, "seed must not exit STARTUP");

        // A tunnel-shaped workload: the app never fills the window, so every
        // round is app-limited, forever. Full-bandwidth detection is skipped
        // on app-limited rounds, so STARTUP never ends; the window must then
        // stay pinned near target_window instead of tracking cumulative acked
        // bytes.
        for _ in 0..500 {
            now = run_round(
                &mut bbr,
                &rtt,
                now,
                &mut pn,
                33,
                1200,
                Duration::from_micros(600),
                true,
            );
        }
        assert_eq!(bbr.mode, Mode::Startup);
        assert!(
            bbr.max_bandwidth.total_bytes_acked() > 20 * bbr.init_cwnd,
            "scenario sanity: plenty of bytes must have been acked"
        );
        assert!(
            bbr.cwnd <= 4 * bbr.init_cwnd,
            "STARTUP cwnd must stay near the BDP-derived target, got {} after {} bytes acked (init_cwnd {})",
            bbr.cwnd,
            bbr.max_bandwidth.total_bytes_acked(),
            bbr.init_cwnd
        );
    }

    #[test]
    fn app_limited_from_birth_does_not_grow_cwnd_unbounded() {
        // A connection that is app-limited from its very first round (a
        // tunnel trickling below link rate, never saturating) exercises the
        // OTHER unbounded-growth path: with no bandwidth samples admitted to
        // the max filter, expected_bytes_acked stays 0, the ack-aggregation
        // epoch never resets, and excess_acked = cumulative acked bytes
        // inflates target_window without bound. App-limited samples must be
        // allowed to RAISE the bandwidth estimate (they are real deliveries;
        // a path cannot fake delivering faster than it can) so the epoch
        // arithmetic engages and the window stays near the real BDP.
        let mut now = Instant::now();
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        bbr.min_rtt_timestamp = Some(now);
        bbr.min_rtt = Duration::from_millis(20);
        let rtt = RttEstimator::new(Duration::from_millis(20));
        let mut pn = 0u64;

        // 500 rounds of a paced ~13 Mbit/s stream (33 x 1200 B per 20 ms
        // round, 600 us spacing), app-limited from the first byte.
        for _ in 0..500 {
            now = run_round(
                &mut bbr,
                &rtt,
                now,
                &mut pn,
                33,
                1200,
                Duration::from_micros(600),
                true,
            );
        }
        assert_eq!(bbr.mode, Mode::Startup);
        assert!(
            bbr.max_bandwidth.total_bytes_acked() > 20 * bbr.init_cwnd,
            "scenario sanity: plenty of bytes must have been acked"
        );
        assert!(
            bbr.cwnd <= 4 * bbr.init_cwnd,
            "app-limited-from-birth cwnd must stay bounded, got {} after {} bytes acked (init_cwnd {})",
            bbr.cwnd,
            bbr.max_bandwidth.total_bytes_acked(),
            bbr.init_cwnd
        );
    }

    #[test]
    fn startup_cwnd_grows_while_below_target_window() {
        let mut now = Instant::now();
        let mut config = BbrConfig::default();
        config.initial_window(12_000);
        let mut bbr = Bbr::new(Arc::new(config), 1200);
        // Seed the recent RTT minimum for the window-arithmetic scenario.
        bbr.min_rtt_timestamp = Some(now);
        // Use the same RTT as the packet delivery model below.
        bbr.min_rtt = Duration::from_millis(20);
        let rtt = RttEstimator::new(Duration::from_millis(20));
        let mut pn = 0u64;

        // Two finite flights seed a target larger than ten initial windows.
        // Their delivery rate includes the RTT, not just ACK spacing.
        for _ in 0..2 {
            now = run_round(
                &mut bbr,
                &rtt,
                now,
                &mut pn,
                100,
                1200,
                Duration::from_micros(10),
                false,
            );
        }
        assert_eq!(bbr.mode, Mode::Startup);

        assert!(bbr.get_target_cwnd(bbr.cwnd_gain) > 10 * bbr.init_cwnd);
        // Isolate the below-target growth contract after establishing a sample.
        bbr.cwnd = bbr.init_cwnd;

        // While cwnd is below the target window, the STARTUP ramp must keep
        // growing it by the acked bytes.
        for _ in 0..100 {
            now = run_round(
                &mut bbr,
                &rtt,
                now,
                &mut pn,
                33,
                1200,
                Duration::from_micros(10),
                true,
            );
        }
        assert_eq!(bbr.mode, Mode::Startup);
        assert!(
            bbr.cwnd > 10 * bbr.init_cwnd,
            "STARTUP must keep ramping cwnd toward a large target, got {} (init_cwnd {})",
            bbr.cwnd,
            bbr.init_cwnd
        );
    }
}

#[cfg(test)]
mod profile_tests {
    use super::*;

    #[test]
    fn configured_profile_controls_initialize_and_drive_bbr() {
        let mut config = BbrConfig::default();
        config
            .initial_window(38_400)
            .high_gain(3.0)
            .high_cwnd_gain(2.25)
            .congestion_window_gain(2.5)
            .startup_rounds_without_growth(4)
            .drain_to_target(false)
            .enable_ack_aggregation_during_startup(true)
            .expire_ack_aggregation_in_startup(true)
            .detect_overshooting(false)
            .bytes_lost_multiplier_while_detecting_overshooting(2)
            .enable_overestimate_avoidance(true)
            .reduce_extra_acked_on_bandwidth_increase(true);
        let mut bbr = Bbr::new(Arc::new(config), 1200);

        assert_eq!(bbr.init_cwnd, 38_400);
        assert_eq!(bbr.pacing_gain, 3.0);
        assert_eq!(bbr.cwnd_gain, 2.25);
        assert_eq!(bbr.drain_gain, 1.0 / 3.0);
        assert_eq!(bbr.config.startup_rounds_without_growth, 4);
        assert!(!bbr.config.drain_to_target);
        assert!(bbr.config.enable_ack_aggregation_during_startup);
        assert!(bbr.config.expire_ack_aggregation_in_startup);
        assert!(!bbr.detect_overshooting);
        assert_eq!(bbr.bytes_lost_multiplier_while_detecting_overshooting, 2);
        assert!(bbr.max_bandwidth.overestimate_avoidance_enabled());
        assert_eq!(bbr.ack_aggregation.bandwidth_threshold, 2.0);
        assert!(bbr.ack_aggregation.reduce_on_bandwidth_increase);

        bbr.enter_probe_bandwidth_mode(Instant::now());
        assert_eq!(bbr.cwnd_gain, 2.5);
    }

    #[test]
    fn startup_overshoot_reduces_pacing_rate_like_go_bbr() {
        let mut config = BbrConfig::default();
        config
            .initial_window(38_400)
            .high_gain(2.25)
            .detect_overshooting(true)
            .bytes_lost_multiplier_while_detecting_overshooting(1);
        let mut bbr = Bbr::new(Arc::new(config), 1200);
        let start = Instant::now();
        bbr.max_bandwidth.on_sent(start, 1, 1200, 0);
        bbr.max_bandwidth
            .on_sent(start + Duration::from_millis(10), 2, 1200, 1200);
        bbr.max_bandwidth
            .on_ack(start + Duration::from_millis(20), 1);
        bbr.max_bandwidth
            .on_ack(start + Duration::from_millis(30), 2);
        bbr.max_bandwidth.update_estimate(0);
        assert_eq!(bbr.max_bandwidth.get_estimate(), 80_000);

        bbr.min_rtt = Duration::from_millis(100);
        bbr.pacing_rate = 1_000_000;
        bbr.loss_state.lost_bytes = 40_000;
        bbr.calculate_pacing_rate();

        assert_eq!(bbr.pacing_rate, 384_000);
        assert!(!bbr.detect_overshooting);
        assert_eq!(bbr.bytes_lost_while_detecting_overshooting, 0);
    }

    #[test]
    fn startup_loss_exit_requires_eight_events_and_two_percent_of_inflight() {
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        let now = Instant::now();

        for packet_number in 1..8 {
            bbr.on_sent(now, 250, packet_number, 99_750);
            bbr.on_packet_lost(packet_number, 250);
            bbr.on_congestion_event(now, now, false, 250, 1, Some(packet_number), Some(100_000));
        }
        assert!(
            !bbr.should_exit_startup_due_to_loss(bbr.max_bandwidth.last_event_packet_send_state())
        );

        bbr.on_sent(now, 250, 8, 99_750);
        bbr.on_packet_lost(8, 250);
        bbr.on_congestion_event(now, now, false, 250, 1, Some(8), Some(100_000));
        assert!(
            !bbr.should_exit_startup_due_to_loss(bbr.max_bandwidth.last_event_packet_send_state())
        );

        bbr.on_sent(now, 1, 9, 99_999);
        bbr.on_packet_lost(9, 1);
        bbr.on_congestion_event(now, now, false, 1, 1, Some(9), Some(100_000));
        assert!(
            bbr.should_exit_startup_due_to_loss(bbr.max_bandwidth.last_event_packet_send_state())
        );
    }

    #[test]
    fn recovery_stays_disabled_until_startup_has_exited() {
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        bbr.loss_state.lost_bytes = 1200;

        bbr.update_recovery_state(false);
        assert_eq!(bbr.recovery_state, RecoveryState::NotInRecovery);

        bbr.is_at_full_bandwidth = true;
        bbr.update_recovery_state(false);
        assert_eq!(bbr.recovery_state, RecoveryState::Conservation);
    }

    #[test]
    fn loss_only_event_does_not_enter_recovery() {
        let now = Instant::now();
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        bbr.is_at_full_bandwidth = true;
        bbr.mode = Mode::ProbeBw;
        bbr.min_rtt = Duration::from_millis(100);
        bbr.min_rtt_timestamp = Some(now);
        bbr.on_sent(now, 1200, 10, 1200);
        bbr.on_packet_lost(10, 1200);
        bbr.on_congestion_event(now, now, false, 1200, 1, Some(10), Some(2400));

        bbr.on_end_acks(now, 1200, false, None);

        assert_eq!(bbr.recovery_state, RecoveryState::NotInRecovery);
        assert_eq!(bbr.end_recovery_at_packet_number, 0);
        assert_eq!(bbr.recovery_window, 0);
        assert_eq!(bbr.loss_state.lost_bytes, 0);
    }

    #[test]
    fn loss_only_event_keeps_recovery_boundary_and_accounts_lost_bytes() {
        let now = Instant::now();
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        bbr.is_at_full_bandwidth = true;
        bbr.mode = Mode::ProbeBw;
        bbr.min_rtt = Duration::from_millis(100);
        bbr.min_rtt_timestamp = Some(now);
        bbr.recovery_state = RecoveryState::Growth;
        bbr.end_recovery_at_packet_number = 5;
        bbr.recovery_window = 24_000;
        bbr.on_sent(now, 1200, 10, 1200);
        bbr.on_packet_lost(10, 1200);
        bbr.on_congestion_event(now, now, false, 1200, 1, Some(10), Some(2400));

        bbr.on_end_acks(now, 1200, false, None);

        assert_eq!(bbr.recovery_state, RecoveryState::Growth);
        assert_eq!(bbr.end_recovery_at_packet_number, 5);
        assert_eq!(bbr.recovery_window, 22_800);
        assert_eq!(bbr.loss_state.lost_bytes, 0);
    }

    #[test]
    fn ack_and_loss_event_still_enters_recovery() {
        let now = Instant::now();
        let ack_at = now + Duration::from_millis(100);
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        bbr.is_at_full_bandwidth = true;
        bbr.mode = Mode::ProbeBw;
        bbr.min_rtt = Duration::from_millis(100);
        bbr.min_rtt_timestamp = Some(now);
        bbr.on_sent(now, 1200, 10, 1200);
        bbr.on_sent(now, 1200, 11, 2400);
        bbr.on_ack(
            ack_at,
            now,
            10,
            1200,
            1200,
            false,
            &RttEstimator::new(Duration::from_millis(100)),
        );
        bbr.on_packet_lost(11, 1200);
        bbr.on_congestion_event(ack_at, now, false, 1200, 1, Some(11), Some(3600));

        bbr.on_end_acks(ack_at, 1200, false, Some(10));

        assert_eq!(bbr.recovery_state, RecoveryState::Conservation);
        assert_eq!(bbr.end_recovery_at_packet_number, 11);
        assert_eq!(bbr.recovery_window, bbr.min_cwnd);
    }

    #[test]
    fn conservative_ack_threshold_starts_a_new_epoch_at_twice_bandwidth() {
        let start = Instant::now();
        let mut conservative = AckAggregationState::new(2.0, false);
        assert_eq!(
            conservative.update_ack_aggregation_bytes(1000, start, 1, 6000, false),
            0
        );
        assert_eq!(
            conservative.update_ack_aggregation_bytes(
                1000,
                start + Duration::from_millis(100),
                1,
                6000,
                false,
            ),
            0
        );

        let mut standard = AckAggregationState::new(1.0, false);
        standard.update_ack_aggregation_bytes(1000, start, 1, 6000, false);
        assert_eq!(
            standard.update_ack_aggregation_bytes(
                1000,
                start + Duration::from_millis(100),
                1,
                6000,
                false,
            ),
            1400
        );
    }

    #[test]
    fn bandwidth_growth_recalculates_retained_ack_height() {
        let mut filter = AckHeightFilter::default();
        filter.update(AckHeightEvent {
            extra_acked: 900,
            bytes_acked: 1000,
            time_delta: Duration::from_millis(100),
            round: 1,
        });

        filter.recalculate(8000);
        assert_eq!(filter.get(), 200);
    }

    #[test]
    fn newer_app_limited_loss_does_not_end_startup_after_mixed_event() {
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        let sent = Instant::now();
        bbr.on_sent(sent, 1200, 1, 0);
        bbr.max_bandwidth.on_app_limited(1);
        bbr.on_sent(sent + Duration::from_millis(10), 1200, 2, 1200);
        bbr.round_wo_bw_gain = 2;
        bbr.bw_at_last_round = 1_000_000_000;

        let now = sent + Duration::from_millis(100);
        bbr.on_begin_congestion_event(2400);
        bbr.on_ack(
            now,
            sent,
            1,
            1200,
            1200,
            false,
            &RttEstimator::new(Duration::from_millis(100)),
        );
        bbr.on_packet_lost(2, 1200);
        bbr.on_congestion_event(now, sent, false, 1200, 1, Some(2), Some(2400));
        bbr.on_end_acks(now, 0, false, Some(1));

        assert!(
            !bbr.is_at_full_bandwidth,
            "the newest valid send state is app-limited, so this event cannot count a plateau round"
        );
        assert!(bbr.last_sample_is_app_limited);
    }

    #[test]
    fn loss_only_event_updates_last_send_application_limited_state() {
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        let sent = Instant::now();
        bbr.max_bandwidth.on_app_limited(0);
        bbr.on_sent(sent, 1200, 1, 0);
        let now = sent + Duration::from_millis(100);
        bbr.on_begin_congestion_event(1200);
        bbr.on_packet_lost(1, 1200);
        bbr.on_congestion_event(now, sent, false, 1200, 1, Some(1), Some(1200));
        bbr.on_end_acks(now, 0, false, None);
        assert!(bbr.last_sample_is_app_limited);
    }

    #[test]
    fn newer_ack_send_state_wins_over_older_app_limited_loss_control() {
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        let sent = Instant::now();
        bbr.max_bandwidth.on_app_limited(0);
        bbr.on_sent(sent, 1200, 1, 0);
        bbr.on_sent(sent + Duration::from_millis(10), 1200, 2, 1200);
        bbr.max_bandwidth
            .on_ack(sent + Duration::from_millis(50), 2);
        bbr.max_bandwidth.update_estimate(0);
        bbr.max_bandwidth.end_acks(0, false, false);
        bbr.on_sent(sent + Duration::from_millis(60), 1200, 3, 1200);
        let now = sent + Duration::from_millis(160);
        bbr.on_begin_congestion_event(2400);
        bbr.on_ack(
            now,
            sent + Duration::from_millis(60),
            3,
            1200,
            2400,
            false,
            &RttEstimator::new(Duration::from_millis(100)),
        );
        bbr.on_packet_lost(1, 1200);
        bbr.on_congestion_event(now, sent, false, 1200, 1, Some(1), Some(1200));
        bbr.on_end_acks(now, 0, false, Some(3));
        assert!(!bbr.last_sample_is_app_limited);
    }

    #[test]
    fn mixed_app_limited_event_does_not_prove_startup_overshoot() {
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        let sent = Instant::now();
        bbr.on_sent(sent, 1200, 1, 0);
        bbr.max_bandwidth.on_app_limited(1);
        bbr.on_sent(sent + Duration::from_millis(10), 1200, 2, 1200);
        bbr.detect_overshooting = true;
        bbr.pacing_rate = 10_000_000;

        let now = sent + Duration::from_millis(100);
        bbr.on_begin_congestion_event(2400);
        bbr.on_ack(
            now,
            sent,
            1,
            1200,
            1200,
            false,
            &RttEstimator::new(Duration::from_millis(100)),
        );
        bbr.on_packet_lost(2, 1200);
        bbr.on_congestion_event(now, sent, false, 1200, 1, Some(2), Some(2400));
        bbr.on_end_acks(now, 0, false, Some(1));

        assert!(bbr.last_sample_is_app_limited);
        assert!(
            bbr.detect_overshooting,
            "an older full-rate ACK is not the event's send state"
        );
        assert_eq!(bbr.pacing_rate, 10_000_000);
        assert!(!bbr.max_bandwidth.has_non_app_limited_sample());
    }

    #[test]
    fn loss_only_full_rate_send_state_counts_for_overshoot_history() {
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        let sent = Instant::now();
        bbr.on_sent(sent, 1200, 1, 0);
        let now = sent + Duration::from_millis(100);
        bbr.on_begin_congestion_event(1200);
        bbr.on_packet_lost(1, 1200);
        bbr.on_congestion_event(now, sent, false, 1200, 1, Some(1), Some(1200));
        bbr.on_end_acks(now, 0, false, None);

        assert!(!bbr.last_sample_is_app_limited);
        assert!(bbr.max_bandwidth.has_non_app_limited_sample());
    }

    // The aggregate loss callback can name a packet not sampled by this BBR
    // instance (e.g. a packet sent before authentication selected this controller).
    // Its transport metadata must not replace a sampled packet's send state.
    fn startup_loss_state_fixture() -> (Bbr, Instant) {
        let mut config = BbrConfig::default();
        config.allow_startup_loss_probe(true);
        let mut bbr = Bbr::new(Arc::new(config), 1200);
        bbr.loss_events_in_round = 8;
        bbr.bytes_lost_in_round = 1000;
        (bbr, Instant::now())
    }

    #[test]
    fn startup_loss_state_ignores_unknown_ack() {
        let (mut bbr, sent) = startup_loss_state_fixture();
        bbr.on_sent(sent, 1200, 1, 98_800);
        let now = sent + Duration::from_millis(100);
        let rtt = RttEstimator::new(Duration::from_millis(100));
        bbr.on_ack(now, sent, 1, 1200, 100_000, false, &rtt);
        bbr.on_ack(now, sent, 2, 1200, 1200, false, &rtt);
        assert!(
            !bbr.should_exit_startup_due_to_loss(bbr.max_bandwidth.last_event_packet_send_state()),
            "unknown ACK replaced the valid 100000-byte send state"
        );
        bbr.bw_at_last_round = 1_000_000_000;
        bbr.on_end_acks(now, 0, false, Some(2));
        assert!(!bbr.is_at_full_bandwidth);
        assert_eq!(bbr.mode, Mode::Startup);
    }

    #[test]
    fn startup_loss_state_ignores_unknown_aggregate_loss() {
        let (mut bbr, sent) = startup_loss_state_fixture();
        bbr.on_sent(sent, 1200, 1, 98_800);
        let now = sent + Duration::from_millis(100);
        bbr.on_ack(
            now,
            sent,
            1,
            1200,
            100_000,
            false,
            &RttEstimator::new(Duration::from_millis(100)),
        );
        bbr.on_packet_lost(2, 1200);
        bbr.on_congestion_event(now, sent, false, 100, 1, Some(2), Some(1200));
        assert!(
            !bbr.should_exit_startup_due_to_loss(bbr.max_bandwidth.last_event_packet_send_state()),
            "unknown loss replaced the valid ACK's send state"
        );
    }

    #[test]
    fn startup_loss_state_keeps_newest_sampled_loss() {
        let (mut bbr, sent) = startup_loss_state_fixture();
        bbr.on_sent(sent, 1200, 1, 0);
        bbr.on_sent(sent, 1200, 2, 98_800);
        let now = sent + Duration::from_millis(100);
        bbr.on_packet_lost(2, 1200);
        bbr.on_packet_lost(3, 0);
        bbr.on_congestion_event(now, sent, false, 1200, 1, Some(3), Some(1_000_000));
        bbr.on_ack(
            now,
            sent,
            1,
            1200,
            1200,
            false,
            &RttEstimator::new(Duration::from_millis(100)),
        );
        assert!(
            bbr.should_exit_startup_due_to_loss(bbr.max_bandwidth.last_event_packet_send_state()),
            "the newest valid lost packet had 100000 bytes in flight; 2200 lost exceeds 2%"
        );
        bbr.bw_at_last_round = 1_000_000_000;
        bbr.on_end_acks(now, 0, false, Some(1));
        assert!(bbr.is_at_full_bandwidth);
    }

    #[test]
    fn startup_loss_state_retains_zero_duration_ack() {
        let (mut bbr, sent) = startup_loss_state_fixture();
        bbr.on_sent(sent, 1200, 0, 0);
        bbr.on_sent(sent, 1200, 1, 98_800);
        // ACK time equals the sampler's initial timestamp: valid send state,
        // zero-duration rate sample.
        bbr.on_ack(
            sent,
            sent,
            1,
            1200,
            100_000,
            false,
            &RttEstimator::new(Duration::from_millis(100)),
        );
        assert_eq!(bbr.max_bandwidth.get_estimate(), 0);
        bbr.on_congestion_event(sent, sent, false, 100, 1, Some(2), Some(1200));
        assert!(
            !bbr.should_exit_startup_due_to_loss(bbr.max_bandwidth.last_event_packet_send_state()),
            "a valid send state must survive an absent bandwidth sample"
        );
    }
}

#[cfg(test)]
mod round_order_diagnostic {
    use super::*;

    #[test]
    fn first_ack_of_new_round_uses_the_new_round_for_filter_expiry() {
        let mut mismatches = Vec::new();
        for (before, end, after, expected) in [
            (9, 1, 10, 100_000),
            (10, 1, 11, 10_000),
            (10, 2, 10, 100_000),
            (11, 1, 12, 10_000),
        ] {
            let start = Instant::now();
            let mut config = BbrConfig::default();
            config
                .initial_window_packets(32)
                .max_window_packets(20_000)
                .enable_ack_aggregation_during_startup(false)
                .expire_ack_aggregation_in_startup(false)
                .drain_to_target(false);
            let mut b = Bbr::new(Arc::new(config), 1200);
            // Seed a 100 KB/s sample at round zero through the real sampler.
            b.on_sent(start, 10_000, 1, 0);
            assert_eq!(
                b.max_bandwidth
                    .on_ack(start + Duration::from_millis(100), 1),
                Some(false)
            );
            b.max_bandwidth.update_estimate(0);
            b.max_bandwidth.end_acks(0, false, false);
            assert_eq!(b.max_bandwidth.get_estimate(), 100_000);
            b.min_rtt = Duration::from_millis(100);
            b.min_rtt_timestamp = Some(start + Duration::from_millis(100));
            b.round_count = before;
            b.current_round_trip_end_packet_number = end;
            b.max_acked_packet_number = 1;
            let sent = start + Duration::from_millis(200);
            let ack = start + Duration::from_millis(300);
            b.on_sent(sent, 1_000, 2, 0);
            b.on_begin_congestion_event(1_000);
            b.on_ack(
                ack,
                sent,
                2,
                1_000,
                1_000,
                false,
                &RttEstimator::new(Duration::from_millis(100)),
            );
            b.on_end_acks(ack, 0, false, Some(2));
            assert_eq!(b.round_count, after);
            let actual = b.max_bandwidth.get_estimate();
            println!(
                "before={before} end={end} after={after} estimate_bytes_s={actual} expected_go={expected}"
            );
            if actual != expected {
                mismatches.push((before, end, actual, expected));
            }
        }
        assert!(
            mismatches.is_empty(),
            "round-tag divergence: {mismatches:?}"
        );
    }
}

#[cfg(test)]
mod startup_ack_source_tests {
    use super::*;

    fn fixture() -> (Bbr, Instant, RttEstimator) {
        let mut config = BbrConfig::default();
        config.initial_window(9600);
        (
            Bbr::new(Arc::new(config), 1200),
            Instant::now(),
            RttEstimator::new(Duration::from_millis(20)),
        )
    }

    #[test]
    fn startup_ack_source_unknown_ack_does_not_spend_growth_allowance() {
        let (mut b, now, rtt) = fixture();
        b.on_begin_congestion_event(10800);
        b.on_ack(now, now, 1, 9600, 9600, false, &rtt);
        b.on_sent(now, 1200, 2, 0);
        b.on_ack(now, now, 2, 1200, 1200, false, &rtt);
        b.on_end_acks(now, 0, false, Some(2));
        assert_eq!(
            b.window(),
            10800,
            "untracked ACK cannot consume sampler startup allowance"
        );
    }

    #[test]
    fn startup_ack_source_duplicate_ack_does_not_spend_growth_allowance() {
        let (mut b, now, rtt) = fixture();
        b.on_sent(now, 1200, 1, 0);
        b.on_begin_congestion_event(1200);
        b.on_ack(now, now, 1, 1200, 1200, false, &rtt);
        for _ in 0..7 {
            b.on_ack(now, now, 1, 1200, 1200, false, &rtt);
        }
        b.on_end_acks(now, 0, false, Some(1));
        assert_eq!(
            b.window(),
            10800,
            "retired ACK cannot consume sampler startup allowance"
        );
    }

    #[test]
    fn startup_ack_source_tracked_zero_interval_ack_spends_allowance() {
        let (mut b, now, rtt) = fixture();
        b.on_sent(now, 9600, 1, 0);
        b.on_begin_congestion_event(9600);
        b.on_ack(now, now, 1, 9600, 9600, false, &rtt);
        b.on_end_acks(now, 0, false, Some(1));
        assert_eq!(
            b.window(),
            9600,
            "tracked ACK counts even without a rate sample"
        );
    }
}

#[cfg(test)]
mod transport_app_limited_tests {
    use super::*;

    #[test]
    fn bbr_app_limited_hint_marks_future_sends_without_rewriting_history() {
        let now = Instant::now();
        let mut config = BbrConfig::default();
        config.initial_window_packets(32);
        let mut bbr = Bbr::new(Arc::new(config), 1200);
        let rtt = RttEstimator::new(Duration::from_millis(100));
        let mut sent = now;
        for (packet, hint, expected_sample) in
            [(1, true, false), (2, false, true), (3, false, false)]
        {
            // Above the heuristic's target: only the real application hint
            // can mark packet 2. Packet 3 follows the ACK beyond the marker.
            bbr.on_sent(sent, 1200, packet, 80_000);
            let acked = sent + Duration::from_millis(100);
            assert!(
                bbr.get_target_cwnd(1.0) < 81_200,
                "heuristic must not mark this fixture"
            );
            bbr.on_begin_congestion_event(81_200);
            bbr.on_ack(acked, sent, packet, 1200, 81_200, hint, &rtt);
            let state = bbr.max_bandwidth.last_event_packet_send_state().unwrap();
            assert_eq!(state.app_limited, expected_sample, "packet={packet}");
            bbr.on_end_acks(acked, 80_000, hint, Some(packet));
            if hint {
                bbr.on_app_limited();
            }
            assert_eq!(
                bbr.last_sample_is_app_limited, expected_sample,
                "packet={packet}"
            );
            sent = acked + Duration::from_millis(1);
        }
    }
}

#[cfg(test)]
mod app_limited_marker_boundary_tests {
    use super::*;

    #[test]
    fn stale_ack_hint_does_not_extend_an_exhausted_send_marker() {
        let now = Instant::now();
        let mut config = BbrConfig::default();
        config.initial_window_packets(32);
        let mut bbr = Bbr::new(Arc::new(config), 1200);
        let rtt = RttEstimator::new(Duration::from_millis(100));
        // A real exhaustion observation before packet 1 marks that packet.
        // The next ACK is beyond this marker and ends that limited phase.
        bbr.max_bandwidth.on_app_limited(0);
        for (packet, expected) in [(1, true), (2, false)] {
            let sent = now + Duration::from_millis(packet * 101);
            bbr.on_sent(sent, 1200, packet, 80_000);
            let acked = sent + Duration::from_millis(100);
            assert!(bbr.get_target_cwnd(1.0) < 81_200);
            bbr.on_begin_congestion_event(81_200);
            bbr.on_ack(acked, sent, packet, 1200, 81_200, true, &rtt);
            assert_eq!(
                bbr.max_bandwidth
                    .last_event_packet_send_state()
                    .unwrap()
                    .app_limited,
                expected,
                "packet={packet}: no new transmit exhaustion occurred"
            );
            // Historical ACK-time state must not create a new send marker.
            bbr.on_end_acks(acked, 80_000, true, Some(packet));
        }
    }
}

#[cfg(test)]
mod limited_flight_tests {
    use super::*;

    /// In recovery after leaving STARTUP, with a 120 kB target flight
    fn recovering(excessive_loss_in_last_round: bool) -> Bbr {
        let start = Instant::now();
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        bbr.max_bandwidth.on_sent(start, 1, 12_000, 0);
        bbr.max_bandwidth
            .on_ack(start + Duration::from_millis(10), 1);
        bbr.max_bandwidth.update_estimate(0);
        bbr.max_bandwidth.end_acks(0, false, false);
        bbr.max_sent_packet_number = 1;
        bbr.min_rtt = Duration::from_millis(100);
        bbr.is_at_full_bandwidth = true;
        bbr.enter_probe_bandwidth_mode(start);
        bbr.recovery_state = RecoveryState::Conservation;
        bbr.recovery_window = 24_000;
        bbr.excessive_loss_in_last_round = excessive_loss_in_last_round;
        assert_eq!(bbr.get_target_cwnd(1.0), 120_000);
        bbr
    }

    /// Whether the packet sent after `event` is application-limited
    fn marks_next_send(mut bbr: Bbr, event: impl FnOnce(&mut Bbr)) -> bool {
        let now = Instant::now();
        event(&mut bbr);
        bbr.on_sent(now, 1200, 2, 12_000);
        bbr.max_bandwidth
            .on_ack(now + Duration::from_millis(100), 2)
            .unwrap()
    }

    #[test]
    fn loss_controls_application_limited_marks() {
        for (excessive_loss, expected_heuristic) in [(false, true), (true, false)] {
            assert_eq!(
                marks_next_send(recovering(excessive_loss), |bbr| {
                    bbr.on_begin_congestion_event(12_000)
                }),
                expected_heuristic,
                "excessive_loss={excessive_loss}: in-flight heuristic"
            );
            assert!(
                marks_next_send(recovering(excessive_loss), |bbr| bbr.on_app_limited()),
                "excessive_loss={excessive_loss}: explicit exhaustion must mark the next send"
            );
        }
    }

    #[test]
    fn probe_rtt_marks_despite_excessive_loss() {
        assert!(marks_next_send(recovering(true), |bbr| {
            bbr.mode = Mode::ProbeRtt;
            bbr.maybe_enter_or_exit_probe_rtt(Instant::now(), false, 12_000, false);
        }));
    }

    #[test]
    fn sparse_reverse_traffic_cannot_establish_full_bandwidth_on_loss() {
        // One direction is receiving bulk data but only sending small replies.
        // Even nine distinct losses can cost less than one full datagram.
        let mut config = BbrConfig::default();
        config.initial_window_packets(32);
        let mut bbr = Bbr::new(Arc::new(config), 1452);
        let sent = Instant::now();
        let rtt = RttEstimator::new(Duration::from_millis(210));
        bbr.on_app_limited();
        for pn in 1..=250 {
            bbr.on_sent(sent, 110, pn, (pn - 1) * 110);
        }

        let now = sent + Duration::from_millis(210);
        let mut flight = 250 * 110;
        for pn in 1..=9 {
            bbr.on_begin_congestion_event(flight);
            bbr.on_packet_lost(pn, 110);
            bbr.on_congestion_event(now, sent, false, 110, 1, Some(pn), Some(pn * 110));
            flight -= 110;
            bbr.on_end_acks(now, flight, true, None);
        }
        bbr.on_begin_congestion_event(flight);
        bbr.on_ack(now, sent, 250, 110, 250 * 110, true, &rtt);
        bbr.on_end_acks(now, flight - 110, true, Some(250));
        assert!(!bbr.reached_full_bandwidth());
    }

    #[test]
    fn application_limited_round_with_excessive_loss_leaves_startup() {
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), 1200);
        let rtt = RttEstimator::new(Duration::from_millis(100));
        bbr.loss_events_in_round = 8;
        bbr.bytes_lost_in_round = 1000;
        let sent = Instant::now();
        bbr.max_bandwidth.on_app_limited(0);
        bbr.on_sent(sent, 1200, 1, 0);
        bbr.on_sent(sent, 1200, 2, 48_800);
        let now = sent + Duration::from_millis(100);
        // Above the heuristic's target: no marker outlives this event.
        assert!(bbr.get_target_cwnd(1.0) <= 240_000);
        bbr.on_begin_congestion_event(240_000);
        bbr.on_packet_lost(2, 1200);
        bbr.on_congestion_event(now, sent, false, 1200, 1, Some(2), Some(50_000));
        bbr.on_ack(now, sent, 1, 1200, 1200, false, &rtt);
        bbr.on_end_acks(now, 0, false, Some(1));
        assert!(bbr.last_sample_is_app_limited);
        assert!(
            bbr.is_at_full_bandwidth,
            "2200 bytes over nine loss events exceed 2% of the 50000-byte flight"
        );
        assert!(bbr.excessive_loss_in_last_round);

        // The in-flight heuristic does not mark while the criterion holds.
        bbr.on_begin_congestion_event(1200);
        bbr.on_end_acks(now, 1200, false, None);
        bbr.on_sent(now, 1200, 3, 0);
        // The next round without loss trusts the heuristic again, and the send
        // state recorded under the criterion is not rewritten.
        let later = now + Duration::from_millis(100);
        bbr.on_begin_congestion_event(1200);
        bbr.on_ack(later, now, 3, 1200, 1200, true, &rtt);
        bbr.on_end_acks(later, 0, true, Some(3));
        assert!(!bbr.excessive_loss_in_last_round);
        assert!(!bbr.last_sample_is_app_limited);
        bbr.on_app_limited();
        bbr.on_sent(later, 1200, 4, 0);
        let last = later + Duration::from_millis(100);
        bbr.on_begin_congestion_event(1200);
        bbr.on_ack(last, later, 4, 1200, 1200, true, &rtt);
        bbr.on_end_acks(last, 0, true, Some(4));
        assert!(bbr.last_sample_is_app_limited);
    }
}

#[cfg(test)]
mod policed_path_tests {
    //! A path that is fast and then clamped by a token-bucket policer. The model replays the
    //! connection's callback order: begin(prior in flight), per-packet ACKs, packet- and
    //! time-threshold losses, then end of ACKs. Like `poll_transmit`, the sender reports
    //! `on_app_limited` when its source has nothing to send, unless that source is blocked
    //! on credit. Probe timeouts are simplified to declaring the whole tail lost.
    use super::*;
    use std::collections::{BTreeMap, VecDeque};

    const MTU: u64 = 1200;
    const TICK: Duration = Duration::from_micros(250);

    /// What the application offers the sender
    #[derive(Clone, Copy)]
    enum Source {
        Backlogged,
        /// Keeps at most this many bytes in flight, like a window-limited inner transport
        Window(u64),
        /// Bytes per second
        Rate(f64),
        /// Has data, but at most this many bytes in flight are credited
        Credit(u64),
    }

    struct Policer {
        rate: f64,
        burst: f64,
        from: Duration,
        tokens: f64,
        last: Duration,
    }

    impl Policer {
        fn new(rate: f64, from: Duration) -> Self {
            Self {
                rate,
                burst: 16_384.0,
                from,
                tokens: 16_384.0,
                last: from,
            }
        }

        fn pass(&mut self, at: Duration) -> bool {
            if at < self.from {
                return true;
            }
            self.tokens =
                (self.tokens + (at - self.last).as_secs_f64() * self.rate).min(self.burst);
            self.last = at;
            if self.tokens < MTU as f64 {
                return false;
            }
            self.tokens -= MTU as f64;
            true
        }
    }

    #[derive(Default, Clone, Copy, Debug)]
    struct Totals {
        sent: u64,
        delivered: u64,
        lost: u64,
    }

    impl Totals {
        fn loss(&self) -> f64 {
            self.lost as f64 / self.sent.max(1) as f64
        }
    }

    struct Sim {
        bbr: Bbr,
        rtt: RttEstimator,
        start: Instant,
        clock: Instant,
        one_way: Duration,
        line_rate: f64,
        line_free: Duration,
        policer: Option<Policer>,
        /// Drops every n-th packet before the policer
        drop_every: Option<u64>,
        source: Source,
        /// (period, hold): ACKs due in the first `hold` of each `period` leave
        /// together when it ends, as from a stalled receiver or Wi-Fi uplink
        ack_hold: Option<(Duration, Duration)>,
        /// The simplified PTO declares the tail lost; off for paths that only delay ACKs
        pto_declares_loss: bool,
        produced: f64,
        next_pn: u64,
        /// Packet number -> (sent at, bytes in flight after send)
        outstanding: BTreeMap<u64, (Instant, u64)>,
        in_flight: u64,
        next_send: Instant,
        acks: VecDeque<(Instant, u64)>,
        /// Whether the last transmit attempt found nothing to send, as `Connection::app_limited`
        exhausted: bool,
        last_sent: Instant,
        totals: Totals,
        startup_exit: Option<Duration>,
        entered_recovery: bool,
        /// Largest window after STARTUP
        max_window: u64,
    }

    impl Sim {
        fn new(rtt_ms: u64, line_rate: f64, source: Source) -> Self {
            // EasyTier HY2 standard profile
            let mut config = BbrConfig::default();
            config
                .initial_window_packets(32)
                .max_window_packets(20_000)
                .high_gain(2.885)
                .high_cwnd_gain(2.0)
                .congestion_window_gain(2.0)
                .startup_rounds_without_growth(3)
                .allow_startup_loss_probe(true)
                .drain_to_target(false)
                .enable_ack_aggregation_during_startup(false)
                .expire_ack_aggregation_in_startup(false);
            let start = Instant::now();
            Self {
                bbr: Bbr::new(Arc::new(config), MTU as u16),
                rtt: RttEstimator::new(Duration::from_millis(rtt_ms)),
                start,
                clock: start,
                one_way: Duration::from_millis(rtt_ms) / 2,
                line_rate,
                line_free: Duration::ZERO,
                policer: None,
                drop_every: None,
                source,
                ack_hold: None,
                pto_declares_loss: true,
                produced: 0.0,
                next_pn: 0,
                outstanding: BTreeMap::new(),
                in_flight: 0,
                next_send: start,
                acks: VecDeque::new(),
                exhausted: false,
                last_sent: start,
                totals: Totals::default(),
                startup_exit: None,
                entered_recovery: false,
                max_window: 0,
            }
        }

        fn pacing_rate(&self) -> f64 {
            match self.bbr.pacing_rate {
                0 => self.bbr.window() as f64 / self.rtt.get().as_secs_f64(),
                rate => rate as f64,
            }
        }

        fn estimate(&self) -> f64 {
            self.bbr.max_bandwidth.get_estimate() as f64
        }

        fn send(&mut self, now: Instant) {
            if self.next_send + TICK < now {
                self.next_send = now - TICK;
            }
            if let Source::Rate(rate) = self.source {
                self.produced = (self.produced + rate * TICK.as_secs_f64()).min(4.0 * MTU as f64);
            }
            loop {
                let sendable = match self.source {
                    Source::Backlogged => true,
                    Source::Window(limit) | Source::Credit(limit) => self.in_flight + MTU <= limit,
                    Source::Rate(_) => self.produced >= MTU as f64,
                };
                if !sendable {
                    self.exhausted = true;
                    if !matches!(self.source, Source::Credit(_)) {
                        self.bbr.on_app_limited();
                    }
                    return;
                }
                if self.in_flight >= self.bbr.window() || self.next_send > now {
                    self.exhausted = false;
                    return;
                }
                if let Source::Rate(_) = self.source {
                    self.produced -= MTU as f64;
                }
                let pn = self.next_pn;
                self.next_pn += 1;
                self.bbr.on_sent(now, MTU, pn, self.in_flight);
                self.last_sent = now;
                self.in_flight += MTU;
                self.outstanding.insert(pn, (now, self.in_flight));
                self.totals.sent += MTU;
                self.next_send += Duration::from_secs_f64(MTU as f64 / self.pacing_rate());
                let departure = self.line_free.max(now - self.start)
                    + Duration::from_secs_f64(MTU as f64 / self.line_rate);
                self.line_free = departure;
                let arrival = departure + self.one_way;
                if self.drop_every.is_some_and(|n| pn % n == n - 1)
                    || self.policer.as_mut().is_some_and(|p| !p.pass(arrival))
                {
                    continue;
                }
                let mut ack_at = arrival + self.one_way;
                if let Some((period, hold)) = self.ack_hold {
                    let phase =
                        Duration::from_nanos((ack_at.as_nanos() % period.as_nanos()) as u64);
                    if phase < hold {
                        ack_at += hold - phase;
                    }
                }
                self.acks.push_back((self.start + ack_at, pn));
            }
        }

        fn receive_acks(&mut self, now: Instant) {
            let mut acked = Vec::new();
            while self.acks.front().is_some_and(|(at, _)| *at <= now) {
                acked.push(self.acks.pop_front().unwrap().1);
            }
            let Some(&largest) = acked.iter().max() else {
                return;
            };
            self.bbr.on_begin_congestion_event(self.in_flight);
            if let Some(&(sent, _)) = self.outstanding.get(&largest) {
                self.rtt.update(Duration::ZERO, now - sent);
            }
            for pn in acked {
                if let Some((sent, flight)) = self.outstanding.remove(&pn) {
                    self.bbr
                        .on_ack(now, sent, pn, MTU, flight, self.exhausted, &self.rtt);
                    self.in_flight -= MTU;
                    self.totals.delivered += MTU;
                }
            }
            // RFC 9002 packet (3) and time (9/8 RTT) thresholds
            let threshold = self.rtt.conservative() * 9 / 8;
            let lost = self
                .outstanding
                .range(..largest)
                .filter(|(pn, (sent, _))| **pn + 3 <= largest || *sent + threshold <= now)
                .map(|(pn, v)| (*pn, *v))
                .collect::<Vec<_>>();
            self.declare_lost(now, &lost);
            self.bbr
                .on_end_acks(now, self.in_flight, self.exhausted, Some(largest));
        }

        fn declare_lost(&mut self, now: Instant, lost: &[(u64, (Instant, u64))]) {
            let Some(&(last_pn, (last_sent, last_flight))) = lost.last() else {
                return;
            };
            for (pn, _) in lost {
                self.outstanding.remove(pn);
                self.bbr.on_packet_lost(*pn, MTU);
                self.in_flight -= MTU;
                self.totals.lost += MTU;
            }
            self.bbr.on_congestion_event(
                now,
                last_sent,
                false,
                MTU * lost.len() as u64,
                lost.len() as u64,
                Some(last_pn),
                Some(last_flight),
            );
        }

        fn probe_timeout(&mut self, now: Instant) {
            // Armed from the newest send, including the peer's default 25 ms maximum ACK delay
            let pto = self.rtt.pto_base() + Duration::from_millis(25);
            if !self.pto_declares_loss || self.outstanding.is_empty() || now < self.last_sent + pto
            {
                return;
            }
            let lost = self
                .outstanding
                .iter()
                .map(|(pn, v)| (*pn, *v))
                .collect::<Vec<_>>();
            self.bbr.on_begin_congestion_event(self.in_flight);
            self.declare_lost(now, &lost);
            self.bbr
                .on_end_acks(now, self.in_flight, self.exhausted, None);
        }

        /// Runs until `until` after the start; returns the totals of that interval
        fn run_until(&mut self, until: Duration) -> Totals {
            let before = self.totals;
            while self.clock < self.start + until {
                let now = self.clock;
                self.receive_acks(now);
                self.probe_timeout(now);
                self.send(now);
                if self.startup_exit.is_none() && self.bbr.is_at_full_bandwidth {
                    self.startup_exit = Some(now - self.start);
                }
                self.entered_recovery |= self.bbr.recovery_state.in_recovery();
                if self.bbr.is_at_full_bandwidth {
                    self.max_window = self.max_window.max(self.bbr.window());
                }
                self.clock += TICK;
            }
            let t = Totals {
                sent: self.totals.sent - before.sent,
                delivered: self.totals.delivered - before.delivered,
                lost: self.totals.lost - before.lost,
            };
            println!(
                "until {until:?}: {t:?} loss={:.1}% estimate={} pacing={} window={} mode={:?} recovery={:?} startup_exit={:?}",
                100.0 * t.loss(),
                self.estimate(),
                self.bbr.pacing_rate,
                self.bbr.window(),
                self.bbr.mode,
                self.bbr.recovery_state,
                self.startup_exit,
            );
            t
        }
    }

    /// 1 Mbit/s
    const POLICED: f64 = 125_000.0;
    /// 20 Mbit/s
    const LINE: f64 = 2_500_000.0;

    #[test]
    fn policed_bulk_sender_estimate_follows_policer() {
        let mut sim = Sim::new(225, 10_000_000.0, Source::Backlogged);
        sim.policer = Some(Policer::new(POLICED, Duration::from_secs(5)));
        sim.run_until(Duration::from_secs(5));
        assert!(sim.bbr.is_at_full_bandwidth);
        sim.run_until(Duration::from_secs(15));
        let late = sim.run_until(Duration::from_secs(25));
        assert!(
            sim.estimate() <= 2.0 * POLICED,
            "estimate stays {:.1}x the policed rate after 20 s",
            sim.estimate() / POLICED
        );
        assert!(late.loss() <= 0.5, "late loss {:.1}%", 100.0 * late.loss());
    }

    #[test]
    fn policed_from_start_estimate_follows_policer() {
        let mut sim = Sim::new(225, 10_000_000.0, Source::Backlogged);
        sim.policer = Some(Policer::new(POLICED, Duration::ZERO));
        sim.run_until(Duration::from_secs(10));
        let late = sim.run_until(Duration::from_secs(20));
        assert!(sim.estimate() <= 2.0 * POLICED);
        assert!(late.loss() <= 0.5, "late loss {:.1}%", 100.0 * late.loss());
    }

    #[test]
    fn policed_window_limited_source_leaves_startup_on_loss() {
        let mut sim = Sim::new(225, 10_000_000.0, Source::Window(64 * 1024));
        sim.policer = Some(Policer::new(POLICED, Duration::from_secs(10)));
        sim.run_until(Duration::from_secs(10));
        assert_eq!(
            sim.bbr.mode,
            Mode::Startup,
            "a window-limited source cannot show a plateau"
        );
        sim.run_until(Duration::from_secs(15));
        assert!(
            sim.startup_exit
                .is_some_and(|exit| exit < Duration::from_secs(15)),
            "STARTUP continued for 5 s of policed loss"
        );
        let late = sim.run_until(Duration::from_secs(40));
        assert!(late.loss() <= 0.5, "late loss {:.1}%", 100.0 * late.loss());
    }

    #[test]
    fn startup_burst_does_not_pin_a_fast_path_to_its_first_flight() {
        // Send at 45 Mbit/s on a 212 ms path. Losing every fourth packet in
        // the first second can flatten the first two bandwidth samples even
        // on an empty link. A real 2 Mbit/s bottleneck must still exit early.
        let offered = 5_625_000.0;
        for capacity in [250_000.0, 25_000_000.0] {
            let mut sim = Sim::new(212, capacity, Source::Rate(offered));
            sim.bbr.random_number_generator = Pcg32::seed_from_u64(0);
            sim.drop_every = Some(4);
            sim.run_until(Duration::from_secs(1));
            if capacity < offered {
                assert!(
                    sim.startup_exit.is_some(),
                    "queued sender stayed in STARTUP"
                );
            }

            sim.drop_every = None;
            let later = sim.run_until(Duration::from_secs(5));
            assert!(
                later.delivered as f64 >= 3.0 * capacity.min(offered),
                "delivered under 75% of available rate after startup loss: {later:?}"
            );
        }
    }

    #[test]
    fn unpoliced_bulk_sender_learns_line_rate() {
        let mut sim = Sim::new(50, LINE, Source::Backlogged);
        let total = sim.run_until(Duration::from_secs(5));
        assert!(sim.bbr.is_at_full_bandwidth);
        assert_eq!(total.lost, 0);
        assert!((0.9 * LINE..=1.1 * LINE).contains(&sim.estimate()));
    }

    /// Learns the line rate, then offers `source` with every 20th packet dropped
    fn learned_then(source: Source) -> (Sim, f64) {
        let mut sim = Sim::new(50, LINE, Source::Backlogged);
        sim.run_until(Duration::from_secs(3));
        let learned = sim.estimate();
        assert!(learned >= 0.9 * LINE);
        sim.source = source;
        sim.drop_every = Some(20);
        let limited = sim.run_until(Duration::from_secs(13));
        assert!(limited.lost > 0 && sim.entered_recovery);
        (sim, learned)
    }

    #[test]
    fn trickle_with_isolated_loss_keeps_learned_estimate() {
        let (mut sim, learned) = learned_then(Source::Rate(LINE / 100.0));
        assert!(
            sim.estimate() >= 0.9 * learned,
            "a trickle cannot measure the path: {} of {learned}",
            sim.estimate()
        );
        sim.source = Source::Backlogged;
        sim.drop_every = None;
        let bulk = sim.run_until(Duration::from_secs(14));
        assert!(
            bulk.delivered as f64 >= 0.6 * LINE,
            "bulk after the trickle delivered {} in 1 s",
            bulk.delivered
        );
    }

    #[test]
    fn credit_limited_flight_with_isolated_loss_keeps_learned_estimate() {
        let (sim, learned) = learned_then(Source::Credit(8 * MTU));
        assert!(
            sim.estimate() >= 0.9 * learned,
            "a credit-limited flight cannot measure the path: {} of {learned}",
            sim.estimate()
        );
    }

    #[test]
    fn application_limited_startup_with_isolated_loss_stays_in_startup() {
        let mut sim = Sim::new(50, LINE, Source::Rate(LINE / 10.0));
        sim.drop_every = Some(50);
        let total = sim.run_until(Duration::from_secs(10));
        assert!(total.lost > 0);
        assert_eq!(sim.bbr.mode, Mode::Startup);
        assert!(!sim.bbr.is_at_full_bandwidth);
    }

    #[test]
    fn trickle_after_excessive_loss_keeps_estimate_and_bulk_resumes() {
        let mut sim = Sim::new(50, LINE, Source::Backlogged);
        sim.run_until(Duration::from_secs(3));
        sim.drop_every = Some(5);
        sim.run_until(Duration::from_secs(5));
        assert!(sim.bbr.excessive_loss_in_last_round);
        let after_loss = sim.estimate();
        sim.drop_every = None;
        sim.source = Source::Rate(LINE / 100.0);
        sim.run_until(Duration::from_secs(5) + Duration::from_millis(200));
        assert!(!sim.bbr.excessive_loss_in_last_round);
        sim.run_until(Duration::from_secs(15));
        assert!(
            sim.estimate() >= 0.9 * after_loss,
            "the trickle replaced {after_loss} with {}",
            sim.estimate()
        );
        sim.source = Source::Backlogged;
        let bulk = sim.run_until(Duration::from_secs(16));
        assert!(bulk.delivered as f64 >= 0.6 * LINE);
    }

    /// Sustained random loss that meets the excessive-loss criterion under a genuinely
    /// application-limited source, then a bulk transfer on the same path
    #[test]
    fn sustained_random_loss_keeps_application_limited_estimate() {
        let mut sim = Sim::new(225, LINE, Source::Backlogged);
        sim.run_until(Duration::from_secs(5));
        let learned = sim.estimate();
        assert!(learned >= 0.9 * LINE);
        sim.source = Source::Rate(LINE / 2.0);
        sim.drop_every = Some(20);
        let limited = sim.run_until(Duration::from_secs(25));
        let limited_estimate = sim.estimate();
        sim.source = Source::Backlogged;
        let first = sim.run_until(Duration::from_secs(27));
        sim.run_until(Duration::from_secs(33));
        let late = sim.run_until(Duration::from_secs(35));
        println!(
            "learned={learned} limited_estimate={limited_estimate} limited_delivered={} bulk_first_2s={} bulk_8_10s={}",
            limited.delivered, first.delivered, late.delivered
        );
        assert!(
            limited_estimate >= 0.9 * learned,
            "an application-limited source replaced {learned} with {limited_estimate}"
        );
        assert!(first.delivered as f64 >= 2.0 * 0.8 * LINE);
        assert!(late.delivered as f64 >= 2.0 * 0.8 * LINE);
    }

    /// 70 Mbit/s behind a Wi-Fi receiver
    const WIFI: f64 = 8_750_000.0;

    /// ACK aggregation adds at most 100 ms of the estimate to the window. Routine
    /// millisecond bunching stays below that; a stalled receiver that releases
    /// 300 ms of ACKs at once would otherwise add the whole stall.
    #[test]
    fn ack_aggregation_allowance_is_capped_at_100ms_of_bandwidth() {
        for (period_ms, hold_ms, min_utilization) in [(8, 4, 0.9), (600, 300, 0.5)] {
            let mut sim = Sim::new(60, WIFI, Source::Backlogged);
            sim.ack_hold = Some((
                Duration::from_millis(period_ms),
                Duration::from_millis(hold_ms),
            ));
            sim.pto_declares_loss = false;
            sim.run_until(Duration::from_secs(3));
            assert!(sim.bbr.is_at_full_bandwidth);
            let late = sim.run_until(Duration::from_secs(10));
            let bdp = 0.060 * WIFI;
            println!(
                "hold {hold_ms}/{period_ms} ms: max_window={} ({:.2} BDP) utilization={:.2} min_rtt={:?}",
                sim.max_window,
                sim.max_window as f64 / bdp,
                late.delivered as f64 / (7.0 * WIFI),
                sim.bbr.min_rtt,
            );
            assert_eq!(late.lost, 0);
            assert!(
                sim.max_window as f64 <= 1.05 * (2.0 * bdp + 0.1 * WIFI),
                "window {} exceeds 2 BDP + 100 ms of bandwidth",
                sim.max_window
            );
            assert!(late.delivered as f64 >= min_utilization * 7.0 * WIFI);
        }
    }

    #[test]
    fn ack_aggregation_does_not_overflow_after_long_idle_period() {
        let start = Instant::now();
        let rtt = RttEstimator::new(Duration::from_millis(100));
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), BASE_DATAGRAM_SIZE as u16);

        // Two packets sent together and acknowledged 50ns apart are rated at 24 GB/s.
        bbr.on_sent(start, BASE_DATAGRAM_SIZE, 0, 0);
        bbr.on_sent(start, BASE_DATAGRAM_SIZE, 1, BASE_DATAGRAM_SIZE);
        let first_ack = start + Duration::from_millis(100);
        bbr.on_ack(
            first_ack,
            start,
            0,
            BASE_DATAGRAM_SIZE,
            BASE_DATAGRAM_SIZE,
            false,
            &rtt,
        );
        bbr.on_end_acks(first_ack, BASE_DATAGRAM_SIZE, false, Some(0));
        let second_ack = first_ack + Duration::from_nanos(50);
        bbr.on_ack(
            second_ack,
            start,
            1,
            BASE_DATAGRAM_SIZE,
            2 * BASE_DATAGRAM_SIZE,
            false,
            &rtt,
        );
        bbr.on_end_acks(second_ack, 0, false, Some(1));

        // An hour at 24 GB/s is more bytes than u64::MAX.
        let later = second_ack + Duration::from_secs(60 * 60);
        bbr.on_sent(later, BASE_DATAGRAM_SIZE, 2, 0);
        let ack_after_idle = later + Duration::from_millis(100);
        bbr.on_ack(
            ack_after_idle,
            later,
            2,
            BASE_DATAGRAM_SIZE,
            BASE_DATAGRAM_SIZE,
            false,
            &rtt,
        );
        bbr.on_end_acks(ack_after_idle, 0, false, Some(2));

        assert_eq!(
            bbr.ack_aggregation.aggregation_epoch_start_time,
            Some(ack_after_idle)
        );
    }

    #[test]
    fn startup_pacing_rate_does_not_overflow_with_large_initial_window() {
        let pacing_rate = |initial_window| {
            let start = Instant::now();
            let rtt = RttEstimator::new(Duration::from_millis(100));
            let mut config = BbrConfig::default();
            config.initial_window(initial_window);
            let mut bbr = Bbr::new(Arc::new(config), BASE_DATAGRAM_SIZE as u16);

            bbr.on_sent(start, BASE_DATAGRAM_SIZE, 0, 0);
            bbr.on_sent(
                start + Duration::from_millis(1),
                BASE_DATAGRAM_SIZE,
                1,
                BASE_DATAGRAM_SIZE,
            );
            let first_ack = start + Duration::from_millis(100);
            bbr.on_ack(
                first_ack,
                start,
                0,
                BASE_DATAGRAM_SIZE,
                BASE_DATAGRAM_SIZE,
                false,
                &rtt,
            );
            bbr.on_end_acks(first_ack, BASE_DATAGRAM_SIZE, false, Some(0));
            let second_ack = first_ack + Duration::from_millis(1);
            bbr.on_ack(
                second_ack,
                start,
                1,
                BASE_DATAGRAM_SIZE,
                2 * BASE_DATAGRAM_SIZE,
                false,
                &rtt,
            );
            bbr.on_end_acks(second_ack, 0, false, Some(1));
            bbr.metrics().pacing_rate
        };

        assert_eq!(pacing_rate(20_000_000_000), Some(200_000_000_000 * 8));
        assert_eq!(pacing_rate(u64::MAX), Some(u64::MAX));
    }

    #[test]
    fn target_cwnd_does_not_overflow_on_high_rtt_burst() {
        let start = Instant::now();
        let rtt = RttEstimator::new(Duration::from_secs(20));
        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), BASE_DATAGRAM_SIZE as u16);

        bbr.on_sent(start, BASE_DATAGRAM_SIZE, 0, 0);
        bbr.on_sent(start, BASE_DATAGRAM_SIZE, 1, BASE_DATAGRAM_SIZE);
        let first_ack = start + Duration::from_secs(20);
        bbr.on_ack(
            first_ack,
            start,
            0,
            BASE_DATAGRAM_SIZE,
            BASE_DATAGRAM_SIZE,
            false,
            &rtt,
        );
        bbr.on_end_acks(first_ack, BASE_DATAGRAM_SIZE, false, Some(0));
        let second_ack = first_ack + Duration::from_nanos(1);
        bbr.on_ack(
            second_ack,
            start,
            1,
            BASE_DATAGRAM_SIZE,
            2 * BASE_DATAGRAM_SIZE,
            false,
            &rtt,
        );
        bbr.on_end_acks(second_ack, 0, false, Some(1));
        bbr.window();
    }
}
