//! cpal output thread + lock-free render path + control handle.
//! Render path: ring (rtrb) -> marker/epoch resolution -> DSP -> FFT tap. No allocation, locks, I/O or panics.

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};

use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::{FromSample, Sample, SampleFormat, SizedSample};
use rtrb::{Consumer, RingBuffer};
use tokio::runtime::Handle;

use crate::audio::decoder::{
    DecoderCmd, DecoderParams, EngineEvent, MARKER_CAPACITY, Marker, TrackRequest, spawn_decoder,
};
use crate::audio::dsp::{Dsp, DspControl, DspProcessor, EQ_BANDS, EqController, MAX_CHANNELS};
use crate::audio::fft::{FftAnalyzer, FftTap, fft_pipeline};
use crate::error::{Result, ZaxyError};

const RING_SECS: f64 = 1.5;
const SCRATCH_FRAMES: usize = 2048;

#[derive(Default)]
pub struct EngineShared {
    pub paused: AtomicBool,
    pub epoch: AtomicU32,
    pub current_track: AtomicU64,
    pub current_duration_frames: AtomicU64,
    pub underruns: AtomicU64,
    pub stream_errors: AtomicU64,
    pub output_latency_frames: AtomicU32,
    pub decoder_idle: AtomicBool,
    pub finished: AtomicBool,
}

// ---------------------------------------------------------------------------
// Real-time renderer
// ---------------------------------------------------------------------------

struct Renderer {
    ring: Consumer<f32>,
    markers: Consumer<Marker>,
    dsp: DspProcessor,
    tap: FftTap,
    shared: Arc<EngineShared>,
    control: Arc<DspControl>,
    channels: usize,
    consumed: u64,
    applied_epoch: u32,
}

fn pop_into(ring: &mut Consumer<f32>, dst: &mut [f32]) {
    if let Ok(chunk) = ring.read_chunk(dst.len()) {
        let (first, second) = chunk.as_slices();
        let split = first.len().min(dst.len());
        let (head, tail) = dst.split_at_mut(split);
        for (d, s) in head.iter_mut().zip(first) {
            *d = *s;
        }
        for (d, s) in tail.iter_mut().zip(second) {
            *d = *s;
        }
        chunk.commit_all();
    }
}

impl Renderer {
    fn new(
        ring: Consumer<f32>,
        markers: Consumer<Marker>,
        dsp: DspProcessor,
        tap: FftTap,
        shared: Arc<EngineShared>,
        control: Arc<DspControl>,
        channels: usize,
    ) -> Self {
        Self { ring, markers, dsp, tap, shared, control, channels, consumed: 0, applied_epoch: 0 }
    }

    /// `out` is interleaved f32 at the device rate. Real-time safe.
    fn render(&mut self, out: &mut [f32]) {
        let ch = self.channels;
        if self.shared.paused.load(Ordering::Relaxed) {
            out.fill(0.0);
            return;
        }
        let total = out.len() / ch;
        let mut filled = 0usize;
        let mut clock = 0usize;

        loop {
            let discarding = self.shared.epoch.load(Ordering::Acquire) != self.applied_epoch;
            if !discarding && filled >= total {
                break;
            }
            // Snapshot availability BEFORE peeking markers: every frame in `avail` has its marker visible.
            let avail = self.ring.slots() / ch;
            let next = self.markers.peek().ok().copied();
            let mut limit = usize::MAX;
            if let Some(m) = next {
                if self.consumed >= m.start_frame {
                    let _ = self.markers.pop();
                    self.applied_epoch = m.epoch;
                    self.shared.current_track.store(m.track_id, Ordering::Release);
                    self.shared
                        .current_duration_frames
                        .store(m.duration_frames, Ordering::Release);
                    self.control.set_played_frames(m.offset_frames);
                    clock = 0;
                    continue;
                }
                limit = usize::try_from(m.start_frame - self.consumed).unwrap_or(usize::MAX);
            }
            let want = if discarding {
                avail.min(limit)
            } else {
                avail.min(limit).min(total - filled)
            };
            if want == 0 {
                break;
            }
            let ok = if discarding {
                if let Ok(chunk) = self.ring.read_chunk(want * ch) {
                    chunk.commit_all();
                }
                true
            } else {
                match out.get_mut(filled * ch..(filled + want) * ch) {
                    Some(dst) => {
                        pop_into(&mut self.ring, dst);
                        filled += want;
                        clock += want;
                        true
                    }
                    None => false,
                }
            };
            if !ok {
                break;
            }
            self.consumed += want as u64;
        }

        if let Some(tail) = out.get_mut(filled * ch..) {
            tail.fill(0.0);
        }
        if filled < total {
            if self.shared.decoder_idle.load(Ordering::Acquire) {
                self.shared.finished.store(true, Ordering::Release);
            } else if self.shared.epoch.load(Ordering::Relaxed) == self.applied_epoch {
                self.shared.underruns.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.dsp.process(out, clock);
        self.tap.push_interleaved(out);
    }
}

fn build_stream<T>(
    device: &cpal::Device,
    config: &cpal::StreamConfig,
    mut renderer: Renderer,
) -> Result<cpal::Stream>
where
    T: SizedSample + FromSample<f32>,
{
    let rate = f64::from(config.sample_rate.0);
    let mut scratch = vec![0.0f32; SCRATCH_FRAMES * renderer.channels];
    let shared = Arc::clone(&renderer.shared);
    let error_shared = Arc::clone(&renderer.shared);
    let stream = device.build_output_stream(
        config,
        move |data: &mut [T], info: &cpal::OutputCallbackInfo| {
            let ts = info.timestamp();
            if let Some(lead) = ts.playback.duration_since(&ts.callback) {
                shared
                    .output_latency_frames
                    .store((lead.as_secs_f64() * rate) as u32, Ordering::Relaxed);
            }
            for chunk in data.chunks_mut(scratch.len()) {
                let Some(buf) = scratch.get_mut(..chunk.len()) else {
                    continue;
                };
                renderer.render(buf);
                for (dst, &src) in chunk.iter_mut().zip(buf.iter()) {
                    *dst = T::from_sample(src);
                }
            }
        },
        move |err| {
            error_shared.stream_errors.fetch_add(1, Ordering::Relaxed);
            eprintln!("zaxy audio stream error: {err}");
        },
        None,
    )?;
    Ok(stream)
}

fn build_for_format(
    format: SampleFormat,
    device: &cpal::Device,
    config: &cpal::StreamConfig,
    renderer: Renderer,
) -> Result<cpal::Stream> {
    match format {
        SampleFormat::F32 => build_stream::<f32>(device, config, renderer),
        SampleFormat::I16 => build_stream::<i16>(device, config, renderer),
        SampleFormat::U16 => build_stream::<u16>(device, config, renderer),
        SampleFormat::I32 => build_stream::<i32>(device, config, renderer),
        other => Err(ZaxyError::UnsupportedFormat(format!("output sample format {other:?}"))),
    }
}

// ---------------------------------------------------------------------------
// Control handle (Send + Sync; the non-Send cpal::Stream lives on its own thread)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineStatus {
    pub track_id: u64,
    pub position_ms: u64,
    pub duration_ms: u64,
    pub paused: bool,
    pub finished: bool,
    pub underruns: u64,
}

pub struct EngineHandle {
    pub shared: Arc<EngineShared>,
    pub control: Arc<DspControl>,
    sample_rate: u32,
    channels: usize,
    cmd_tx: Sender<DecoderCmd>,
    eq: Mutex<EqController>,
    fft: Mutex<Option<FftAnalyzer>>,
    events: Mutex<Option<Receiver<EngineEvent>>>,
    shutdown: Option<Sender<()>>,
    audio_join: Option<JoinHandle<()>>,
    decoder_join: Option<JoinHandle<()>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl EngineHandle {
    pub fn start(rt: Handle) -> Result<Self> {
        let device = cpal::default_host()
            .default_output_device()
            .ok_or_else(|| ZaxyError::Device("no default output device".into()))?;
        let supported = device.default_output_config()?;
        let format = supported.sample_format();
        let mut config = supported.config();
        if usize::from(config.channels) > MAX_CHANNELS {
            config.channels = 2;
        }
        let sample_rate = config.sample_rate.0;
        let channels = usize::from(config.channels);

        let ring_frames = (RING_SECS * f64::from(sample_rate)) as usize;
        let (ring_tx, ring_rx) = RingBuffer::<f32>::new(ring_frames * channels);
        let (marker_tx, marker_rx) = RingBuffer::<Marker>::new(MARKER_CAPACITY);
        let Dsp { processor, eq, control } = Dsp::new(sample_rate, channels)?;
        let (tap, analyzer) = fft_pipeline(sample_rate, channels)?;
        let shared = Arc::new(EngineShared::default());
        shared.decoder_idle.store(true, Ordering::Release);

        let renderer = Renderer::new(
            ring_rx,
            marker_rx,
            processor,
            tap,
            Arc::clone(&shared),
            Arc::clone(&control),
            channels,
        );

        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<()>>(1);
        let (shutdown_tx, shutdown_rx) = mpsc::channel::<()>();
        let audio_join = thread::Builder::new().name("zaxy-audio".into()).spawn(move || {
            match build_for_format(format, &device, &config, renderer) {
                Ok(stream) => match stream.play() {
                    Ok(()) => {
                        let _ = ready_tx.send(Ok(()));
                        let _ = shutdown_rx.recv();
                        drop(stream);
                    }
                    Err(e) => {
                        let _ = ready_tx.send(Err(e.into()));
                    }
                },
                Err(e) => {
                    let _ = ready_tx.send(Err(e));
                }
            }
        })?;
        ready_rx
            .recv()
            .map_err(|_| ZaxyError::InvalidState("audio thread terminated".into()))??;

        let client = reqwest::Client::builder().user_agent("Zaxy/0.1").build()?;
        let (cmd_tx, cmd_rx) = mpsc::channel::<DecoderCmd>();
        let (event_tx, event_rx) = mpsc::channel::<EngineEvent>();
        let decoder_join = spawn_decoder(
            DecoderParams { rt, client, sample_rate, channels },
            cmd_rx,
            event_tx,
            ring_tx,
            marker_tx,
            Arc::clone(&shared),
        )?;

        Ok(Self {
            shared,
            control,
            sample_rate,
            channels,
            cmd_tx,
            eq: Mutex::new(eq),
            fft: Mutex::new(Some(analyzer)),
            events: Mutex::new(Some(event_rx)),
            shutdown: Some(shutdown_tx),
            audio_join: Some(audio_join),
            decoder_join: Some(decoder_join),
        })
    }

    fn send(&self, cmd: DecoderCmd) -> Result<()> {
        self.cmd_tx
            .send(cmd)
            .map_err(|_| ZaxyError::InvalidState("decoder thread stopped".into()))
    }

    fn bump_epoch(&self) -> u32 {
        self.shared.epoch.fetch_add(1, Ordering::AcqRel).wrapping_add(1)
    }

    pub fn sample_rate(&self) -> u32 {
        self.sample_rate
    }

    pub fn channels(&self) -> usize {
        self.channels
    }

    /// Replace everything: flush buffered audio and start `request` immediately.
    pub fn play(&self, request: TrackRequest) -> Result<()> {
        let epoch = self.bump_epoch();
        self.shared.decoder_idle.store(false, Ordering::Release);
        self.shared.finished.store(false, Ordering::Release);
        self.shared.paused.store(false, Ordering::Release);
        self.send(DecoderCmd::Play { request, epoch })
    }

    /// Append to the gapless queue.
    pub fn enqueue(&self, request: TrackRequest) -> Result<()> {
        self.shared.decoder_idle.store(false, Ordering::Release);
        self.shared.finished.store(false, Ordering::Release);
        self.send(DecoderCmd::Enqueue(request))
    }

    pub fn clear_queue(&self) -> Result<()> {
        self.send(DecoderCmd::ClearQueue)
    }

    pub fn seek(&self, position_ms: u64) -> Result<()> {
        let epoch = self.bump_epoch();
        self.send(DecoderCmd::Seek { position_ms, epoch })
    }

    pub fn set_paused(&self, paused: bool) {
        self.shared.paused.store(paused, Ordering::Release);
    }

    pub fn set_volume(&self, volume: f32) {
        self.control.set_volume(volume);
    }

    pub fn set_exciter_mix(&self, mix: f32) {
        self.control.set_exciter_mix(mix);
    }

    pub fn set_eq_band(&self, band: usize, gain_db: f32) -> Result<()> {
        lock(&self.eq).set_band_gain(band, gain_db)
    }

    pub fn set_eq_gains(&self, gains_db: &[f32]) -> Result<()> {
        lock(&self.eq).set_gains(gains_db)
    }

    pub fn set_eq_enabled(&self, enabled: bool) {
        lock(&self.eq).set_enabled(enabled);
    }

    pub fn eq_gains(&self) -> [f32; EQ_BANDS] {
        lock(&self.eq).gains_db()
    }

    /// Latency-compensated playback position of the current track (lyric-sync clock).
    pub fn position_ms(&self) -> u64 {
        let played = self.control.played_frames();
        let latency = u64::from(self.shared.output_latency_frames.load(Ordering::Relaxed));
        played.saturating_sub(latency) * 1000 / u64::from(self.sample_rate.max(1))
    }

    pub fn status(&self) -> EngineStatus {
        let rate = u64::from(self.sample_rate.max(1));
        EngineStatus {
            track_id: self.shared.current_track.load(Ordering::Acquire),
            position_ms: self.position_ms(),
            duration_ms: self.shared.current_duration_frames.load(Ordering::Acquire) * 1000 / rate,
            paused: self.shared.paused.load(Ordering::Acquire),
            finished: self.shared.finished.load(Ordering::Acquire),
            underruns: self.shared.underruns.load(Ordering::Relaxed),
        }
    }

    /// One-shot: hand the analyzer to `FftStream::spawn`.
    pub fn take_fft_analyzer(&self) -> Option<FftAnalyzer> {
        lock(&self.fft).take()
    }

    pub fn put_fft_analyzer(&self, analyzer: FftAnalyzer) {
        *lock(&self.fft) = Some(analyzer);
    }

    pub fn take_events(&self) -> Option<Receiver<EngineEvent>> {
        lock(&self.events).take()
    }
}

impl Drop for EngineHandle {
    fn drop(&mut self) {
        let _ = self.cmd_tx.send(DecoderCmd::Stop);
        self.shutdown.take();
        if let Some(join) = self.decoder_join.take() {
            let _ = join.join();
        }
        if let Some(join) = self.audio_join.take() {
            let _ = join.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marker_flushes_stale_audio() -> Result<()> {
        let Dsp { processor, eq: _eq, control } = Dsp::new(48_000, 2)?;
        let (tap, _analyzer) = fft_pipeline(48_000, 2)?;
        let (mut producer, consumer) = RingBuffer::<f32>::new(4096);
        let (mut marker_tx, marker_rx) = RingBuffer::<Marker>::new(8);
        let shared = Arc::new(EngineShared::default());
        let mut renderer =
            Renderer::new(consumer, marker_rx, processor, tap, Arc::clone(&shared), control, 2);

        let full = |_| ZaxyError::InvalidState("ring full".into());
        for _ in 0..200 {
            producer.push(0.9).map_err(full)?;
        }
        shared.epoch.store(1, Ordering::Release);
        marker_tx
            .push(Marker { start_frame: 100, track_id: 7, offset_frames: 0, duration_frames: 0, epoch: 1 })
            .map_err(|_| ZaxyError::InvalidState("marker ring full".into()))?;
        for _ in 0..100 {
            producer.push(0.25).map_err(full)?;
        }

        let mut out = [0.0f32; 64];
        renderer.render(&mut out);
        assert!(out.iter().all(|s| (s - 0.25).abs() < 1e-4));
        assert_eq!(shared.current_track.load(Ordering::Acquire), 7);
        Ok(())
    }
              }
