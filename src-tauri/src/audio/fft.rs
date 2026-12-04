use std::f32::consts::PI;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use rtrb::{Consumer, Producer, RingBuffer};
use rustfft::num_complex::Complex;
use rustfft::{Fft, FftPlanner};
use tauri::ipc::{Channel, InvokeResponseBody};

use crate::error::{Result, ZaxyError};

pub const FFT_SIZE: usize = 2048;
pub const NUM_BANDS: usize = 64;
pub const TICK_HZ: u32 = 120;

const MIN_HZ: f32 = 20.0;
const MAX_HZ: f32 = 20_000.0;
const DB_FLOOR: f32 = -80.0;
const DB_CEIL: f32 = -10.0;
const TAP_CAPACITY: usize = 16_384;
const ATTACK: f32 = 0.65;
const RELEASE: f32 = 0.18;

// ---------------------------------------------------------------------------
// Audio-thread tap (lock-free, drop-on-full, mono downmix)
// ---------------------------------------------------------------------------

pub struct FftTap {
    producer: Producer<f32>,
    channels: usize,
    inv_channels: f32,
}

impl FftTap {
    /// Real-time safe. Samples that do not fit are dropped; the audio path is never blocked.
    #[inline]
    pub fn push_interleaved(&mut self, data: &[f32]) {
        for frame in data.chunks_exact(self.channels) {
            let mono = frame.iter().sum::<f32>() * self.inv_channels;
            if self.producer.push(mono).is_err() {
                break;
            }
        }
    }
}

pub fn fft_pipeline(sample_rate: u32, channels: usize) -> Result<(FftTap, FftAnalyzer)> {
    let (producer, consumer) = RingBuffer::<f32>::new(TAP_CAPACITY);
    let channels = channels.max(1);
    let tap = FftTap { producer, channels, inv_channels: 1.0 / channels as f32 };
    let analyzer = FftAnalyzer::new(consumer, sample_rate)?;
    Ok((tap, analyzer))
}

// ---------------------------------------------------------------------------
// Analyzer (control-side thread)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
struct BandMap {
    lo: usize,
    hi: usize,
    frac: f32,
    tilt_db: f32,
}

fn build_bands(sample_rate: f32) -> [BandMap; NUM_BANDS] {
    let bin_hz = sample_rate / FFT_SIZE as f32;
    let nyq_bin = FFT_SIZE / 2;
    let top = MAX_HZ.min(sample_rate * 0.5 * 0.98);
    let ratio = top / MIN_HZ;
    std::array::from_fn(|b| {
        let lo_f = MIN_HZ * ratio.powf(b as f32 / NUM_BANDS as f32);
        let hi_f = MIN_HZ * ratio.powf((b + 1) as f32 / NUM_BANDS as f32);
        let center = (lo_f * hi_f).sqrt();
        let tilt_db = 3.0 * (center / 1_000.0).log2();
        let lo = (lo_f / bin_hz).ceil() as usize;
        let hi = ((hi_f / bin_hz).floor() as usize).min(nyq_bin);
        if hi > lo {
            BandMap { lo: lo.min(nyq_bin), hi, frac: 0.0, tilt_db }
        } else {
            let pos = center / bin_hz;
            let base = (pos.floor() as usize).min(nyq_bin - 1);
            BandMap { lo: base, hi: base, frac: (pos - base as f32).clamp(0.0, 1.0), tilt_db }
        }
    })
}

fn push_history(history: &mut [f32], samples: &[f32]) {
    let n = samples.len();
    let cap = history.len();
    if n == 0 {
        return;
    }
    if n >= cap {
        history.copy_from_slice(&samples[n - cap..]);
    } else {
        history.copy_within(n.., 0);
        history[cap - n..].copy_from_slice(samples);
    }
}

fn push_silence(history: &mut [f32], n: usize) {
    let cap = history.len();
    let n = n.min(cap);
    if n == 0 {
        return;
    }
    history.copy_within(n.., 0);
    history[cap - n..].fill(0.0);
}

pub struct FftAnalyzer {
    consumer: Consumer<f32>,
    fft: Arc<dyn Fft<f32>>,
    window: Box<[f32]>,
    history: Box<[f32]>,
    spectrum: Box<[Complex<f32>]>,
    scratch: Box<[Complex<f32>]>,
    magnitudes: Box<[f32]>,
    bands: [BandMap; NUM_BANDS],
    smoothed: [f32; NUM_BANDS],
    norm: f32,
    hop: usize,
}

impl FftAnalyzer {
    pub fn new(consumer: Consumer<f32>, sample_rate: u32) -> Result<Self> {
        if !(8_000..=768_000).contains(&sample_rate) {
            return Err(ZaxyError::InvalidArgument(format!("unsupported sample rate {sample_rate}")));
        }
        let fft = FftPlanner::<f32>::new().plan_fft_forward(FFT_SIZE);
        let scratch_len = fft.get_inplace_scratch_len();
        let window: Box<[f32]> = (0..FFT_SIZE)
            .map(|n| 0.5 * (1.0 - (2.0 * PI * n as f32 / FFT_SIZE as f32).cos()))
            .collect();
        let norm = 2.0 / window.iter().sum::<f32>();
        Ok(Self {
            consumer,
            fft,
            window,
            history: vec![0.0; FFT_SIZE].into_boxed_slice(),
            spectrum: vec![Complex::new(0.0, 0.0); FFT_SIZE].into_boxed_slice(),
            scratch: vec![Complex::new(0.0, 0.0); scratch_len].into_boxed_slice(),
            magnitudes: vec![0.0; FFT_SIZE / 2 + 1].into_boxed_slice(),
            bands: build_bands(sample_rate as f32),
            smoothed: [0.0; NUM_BANDS],
            norm,
            hop: (sample_rate / TICK_HZ) as usize,
        })
    }

    pub fn set_sample_rate(&mut self, sample_rate: u32) -> Result<()> {
        if !(8_000..=768_000).contains(&sample_rate) {
            return Err(ZaxyError::InvalidArgument(format!("unsupported sample rate {sample_rate}")));
        }
        self.bands = build_bands(sample_rate as f32);
        self.hop = (sample_rate / TICK_HZ) as usize;
        Ok(())
    }

    /// One analysis frame: 64 packed little-endian `f32` values in `0.0..=1.0` (256 bytes).
    pub fn tick(&mut self) -> Vec<u8> {
        let mut received = 0usize;
        let available = self.consumer.slots();
        if available > 0 {
            if let Ok(chunk) = self.consumer.read_chunk(available) {
                let (first, second) = chunk.as_slices();
                push_history(&mut self.history, first);
                push_history(&mut self.history, second);
                received = first.len() + second.len();
                chunk.commit_all();
            }
        }
        if received == 0 {
            push_silence(&mut self.history, self.hop);
        }

        for ((dst, &sample), &w) in self
            .spectrum
            .iter_mut()
            .zip(self.history.iter())
            .zip(self.window.iter())
        {
            *dst = Complex::new(sample * w, 0.0);
        }
        self.fft.process_with_scratch(&mut self.spectrum, &mut self.scratch);

        for (mag, c) in self.magnitudes.iter_mut().zip(self.spectrum.iter()) {
            *mag = c.norm() * self.norm;
        }

        let mags: &[f32] = &self.magnitudes;
        let mut out = Vec::with_capacity(NUM_BANDS * 4);
        for (band, prev) in self.bands.iter().zip(self.smoothed.iter_mut()) {
            let m = if band.hi > band.lo {
                mags.get(band.lo..=band.hi)
                    .map_or(0.0, |s| s.iter().copied().fold(0.0, f32::max))
            } else {
                let a = mags.get(band.lo).copied().unwrap_or(0.0);
                let b = mags.get(band.lo + 1).copied().unwrap_or(a);
                a * (1.0 - band.frac) + b * band.frac
            };
            let db = 20.0 * m.max(1e-9).log10() + band.tilt_db;
            let target = ((db - DB_FLOOR) / (DB_CEIL - DB_FLOOR)).clamp(0.0, 1.0);
            let coeff = if target > *prev { ATTACK } else { RELEASE };
            *prev += (target - *prev) * coeff;
            out.extend_from_slice(&prev.to_le_bytes());
        }
        out
    }
}

// ---------------------------------------------------------------------------
// 120 Hz ticker streaming raw bytes over a Tauri v2 IPC channel.
// NOTE: `Channel<Vec<u8>>` serializes via serde (JSON array); the binary path is
// `Channel<InvokeResponseBody>` + `InvokeResponseBody::Raw`, delivered as an ArrayBuffer.
// ---------------------------------------------------------------------------

pub struct FftStream {
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
}

impl FftStream {
    pub fn spawn(analyzer: FftAnalyzer, channel: Channel<InvokeResponseBody>) -> Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let join = thread::Builder::new()
            .name("zaxy-fft".into())
            .spawn(move || run_loop(analyzer, channel, flag))?;
        Ok(Self { stop, join: Some(join) })
    }

    pub fn stop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.join.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for FftStream {
    fn drop(&mut self) {
        self.stop();
    }
}

fn run_loop(mut analyzer: FftAnalyzer, channel: Channel<InvokeResponseBody>, stop: Arc<AtomicBool>) {
    let period = Duration::from_secs_f64(1.0 / f64::from(TICK_HZ));
    let mut next = Instant::now() + period;
    while !stop.load(Ordering::Acquire) {
        let now = Instant::now();
        if next > now {
            thread::sleep(next - now);
        }
        let frame = analyzer.tick();
        if channel.send(InvokeResponseBody::Raw(frame)).is_err() {
            break;
        }
        next += period;
        let now = Instant::now();
        if now > next + period {
            next = now + period;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sine_peaks_in_expected_band() -> Result<()> {
        let (mut tap, mut analyzer) = fft_pipeline(48_000, 1)?;
        let signal: Vec<f32> = (0..4096)
            .map(|n| 0.5 * (2.0 * PI * 1_000.0 * n as f32 / 48_000.0).sin())
            .collect();
        tap.push_interleaved(&signal);
        let bytes = analyzer.tick();
        assert_eq!(bytes.len(), NUM_BANDS * 4);
        let values: Vec<f32> = bytes
            .chunks_exact(4)
            .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
            .collect();
        let (peak, _) = values
            .iter()
            .enumerate()
            .max_by(|a, b| a.1.total_cmp(b.1))
            .ok_or_else(|| ZaxyError::InvalidState("empty spectrum".into()))?;
        assert!((35..=37).contains(&peak));
        Ok(())
    }
}
