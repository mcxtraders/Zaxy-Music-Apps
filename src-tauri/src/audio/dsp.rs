use std::cell::UnsafeCell;
use std::f64::consts::{FRAC_1_SQRT_2, PI};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, Ordering};

use crate::error::{Result, ZaxyError};

pub const EQ_BANDS: usize = 10;
pub const MAX_CHANNELS: usize = 8;
pub const EQ_MAX_GAIN_DB: f32 = 12.0;
pub const EQ_FREQS_HZ: [f64; EQ_BANDS] = [
    31.25, 62.5, 125.0, 250.0, 500.0, 1_000.0, 2_000.0, 4_000.0, 8_000.0, 16_000.0,
];

const EQ_Q: f64 = 1.414;
const EXCITER_HPF_HZ: f64 = 3_500.0;
const EXCITER_DRIVE: f64 = 3.0;
const EXCITER_BIAS: f64 = 0.08;
const EXCITER_MAX_MIX: f32 = 0.5;
const MAX_VOLUME: f32 = 2.0;
/// 10^(-0.1 / 20)
const LIMIT_CEIL: f64 = 0.988_553_094_656_938_6;
const LIMIT_KNEE: f64 = 0.7;
const DENORMAL_FLOOR: f64 = 1e-20;

// ---------------------------------------------------------------------------
// Wait-free SPSC triple buffer (writer never blocks reader, reader never blocks writer)
// ---------------------------------------------------------------------------

const DIRTY: u8 = 0b100;
const IDX_MASK: u8 = 0b011;

struct Shared<T> {
    slots: [UnsafeCell<T>; 3],
    middle: AtomicU8,
}

// SAFETY: each slot is accessed by exactly one side at a time. The writer owns `back`, the
// reader owns `front`, and ownership of the third slot is transferred through the `middle`
// atomic with AcqRel swaps, which establishes the required happens-before edges.
unsafe impl<T: Send> Sync for Shared<T> {}

pub struct TripleWriter<T> {
    shared: Arc<Shared<T>>,
    back: u8,
}

pub struct TripleReader<T> {
    shared: Arc<Shared<T>>,
    front: u8,
}

pub fn triple_buffer<T: Copy + Send>(init: T) -> (TripleWriter<T>, TripleReader<T>) {
    let shared = Arc::new(Shared {
        slots: [UnsafeCell::new(init), UnsafeCell::new(init), UnsafeCell::new(init)],
        middle: AtomicU8::new(1),
    });
    (
        TripleWriter { shared: Arc::clone(&shared), back: 0 },
        TripleReader { shared, front: 2 },
    )
}

impl<T: Copy> TripleWriter<T> {
    pub fn publish(&mut self, value: T) {
        // SAFETY: `back` is exclusively owned by this writer until swapped into `middle`.
        unsafe {
            *self.shared.slots[usize::from(self.back % 3)].get() = value;
        }
        let prev = self.shared.middle.swap(self.back | DIRTY, Ordering::AcqRel);
        self.back = prev & IDX_MASK;
    }
}

impl<T: Copy> TripleReader<T> {
    /// Wait-free, allocation-free; safe to call from the audio callback.
    pub fn read(&mut self) -> &T {
        if self.shared.middle.load(Ordering::Relaxed) & DIRTY != 0 {
            let prev = self.shared.middle.swap(self.front, Ordering::AcqRel);
            self.front = prev & IDX_MASK;
        }
        // SAFETY: `front` is exclusively owned by this reader until swapped into `middle`.
        unsafe { &*self.shared.slots[usize::from(self.front % 3)].get() }
    }
}

// ---------------------------------------------------------------------------
// Biquad (Direct Form II Transposed, f64 state for stable low-frequency bands)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
pub struct BiquadCoeffs {
    pub b0: f64,
    pub b1: f64,
    pub b2: f64,
    pub a1: f64,
    pub a2: f64,
}

impl BiquadCoeffs {
    pub const IDENTITY: Self = Self { b0: 1.0, b1: 0.0, b2: 0.0, a1: 0.0, a2: 0.0 };

    fn normalized(b0: f64, b1: f64, b2: f64, a0: f64, a1: f64, a2: f64) -> Self {
        let inv = 1.0 / a0;
        Self { b0: b0 * inv, b1: b1 * inv, b2: b2 * inv, a1: a1 * inv, a2: a2 * inv }
    }

    /// RBJ peaking EQ.
    pub fn peaking(sample_rate: f64, freq: f64, q: f64, gain_db: f64) -> Self {
        let f0 = freq.min(sample_rate * 0.45);
        let a = 10f64.powf(gain_db / 40.0);
        let w0 = 2.0 * PI * f0 / sample_rate;
        let (sin, cos) = w0.sin_cos();
        let alpha = sin / (2.0 * q);
        Self::normalized(
            1.0 + alpha * a,
            -2.0 * cos,
            1.0 - alpha * a,
            1.0 + alpha / a,
            -2.0 * cos,
            1.0 - alpha / a,
        )
    }

    /// RBJ 2nd-order high-pass.
    pub fn high_pass(sample_rate: f64, freq: f64, q: f64) -> Self {
        let f0 = freq.min(sample_rate * 0.45);
        let w0 = 2.0 * PI * f0 / sample_rate;
        let (sin, cos) = w0.sin_cos();
        let alpha = sin / (2.0 * q);
        Self::normalized(
            (1.0 + cos) * 0.5,
            -(1.0 + cos),
            (1.0 + cos) * 0.5,
            1.0 + alpha,
            -2.0 * cos,
            1.0 - alpha,
        )
    }
}

#[derive(Clone, Copy, Default)]
struct BiquadState {
    z1: f64,
    z2: f64,
}

impl BiquadState {
    #[inline(always)]
    fn tick(&mut self, k: &BiquadCoeffs, x: f64) -> f64 {
        let y = k.b0 * x + self.z1;
        self.z1 = k.b1 * x - k.a1 * y + self.z2;
        self.z2 = k.b2 * x - k.a2 * y;
        y
    }

    #[inline(always)]
    fn flush_denormals(&mut self) {
        if self.z1.abs() < DENORMAL_FLOOR {
            self.z1 = 0.0;
        }
        if self.z2.abs() < DENORMAL_FLOOR {
            self.z2 = 0.0;
        }
    }
}

// ---------------------------------------------------------------------------
// EQ control plane (non-RT) -> audio thread via triple buffer
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
pub struct EqState {
    pub coeffs: [BiquadCoeffs; EQ_BANDS],
    /// Bit `n` set => band `n` is non-flat and must run.
    pub active: u16,
}

impl EqState {
    pub const IDENTITY: Self = Self { coeffs: [BiquadCoeffs::IDENTITY; EQ_BANDS], active: 0 };
}

fn build_eq_state(sample_rate: f64, gains: &[f32; EQ_BANDS], enabled: bool) -> EqState {
    let mut state = EqState::IDENTITY;
    if !enabled {
        return state;
    }
    for (band, ((slot, &gain), &freq)) in state
        .coeffs
        .iter_mut()
        .zip(gains.iter())
        .zip(EQ_FREQS_HZ.iter())
        .enumerate()
    {
        if gain.abs() >= 0.01 {
            *slot = BiquadCoeffs::peaking(sample_rate, freq, EQ_Q, f64::from(gain));
            state.active |= 1u16 << band;
        }
    }
    state
}

pub struct EqController {
    writer: TripleWriter<EqState>,
    gains_db: [f32; EQ_BANDS],
    enabled: bool,
    sample_rate: f64,
}

impl EqController {
    pub fn set_band_gain(&mut self, band: usize, gain_db: f32) -> Result<()> {
        if !gain_db.is_finite() {
            return Err(ZaxyError::InvalidArgument("EQ gain must be finite".into()));
        }
        let slot = self
            .gains_db
            .get_mut(band)
            .ok_or_else(|| ZaxyError::InvalidArgument(format!("EQ band {band} out of range")))?;
        *slot = gain_db.clamp(-EQ_MAX_GAIN_DB, EQ_MAX_GAIN_DB);
        self.publish();
        Ok(())
    }

    pub fn set_gains(&mut self, gains_db: &[f32]) -> Result<()> {
        if gains_db.len() != EQ_BANDS || gains_db.iter().any(|g| !g.is_finite()) {
            return Err(ZaxyError::InvalidArgument(format!(
                "expected {EQ_BANDS} finite EQ gains"
            )));
        }
        for (dst, &src) in self.gains_db.iter_mut().zip(gains_db.iter()) {
            *dst = src.clamp(-EQ_MAX_GAIN_DB, EQ_MAX_GAIN_DB);
        }
        self.publish();
        Ok(())
    }

    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        self.publish();
    }

    pub fn set_sample_rate(&mut self, sample_rate: u32) -> Result<()> {
        self.sample_rate = validate_sample_rate(sample_rate)?;
        self.publish();
        Ok(())
    }

    pub fn gains_db(&self) -> [f32; EQ_BANDS] {
        self.gains_db
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    fn publish(&mut self) {
        let state = build_eq_state(self.sample_rate, &self.gains_db, self.enabled);
        self.writer.publish(state);
    }
}

// ---------------------------------------------------------------------------
// Shared atomic control block + sample clock
// ---------------------------------------------------------------------------

pub struct DspControl {
    exciter_mix: AtomicU32,
    volume: AtomicU32,
    played_frames: AtomicU64,
}

impl Default for DspControl {
    fn default() -> Self {
        Self {
            exciter_mix: AtomicU32::new(0.0f32.to_bits()),
            volume: AtomicU32::new(1.0f32.to_bits()),
            played_frames: AtomicU64::new(0),
        }
    }
}

impl DspControl {
    pub fn new_shared() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn set_exciter_mix(&self, mix: f32) {
        if mix.is_finite() {
            self.exciter_mix
                .store(mix.clamp(0.0, EXCITER_MAX_MIX).to_bits(), Ordering::Relaxed);
        }
    }

    pub fn exciter_mix(&self) -> f32 {
        f32::from_bits(self.exciter_mix.load(Ordering::Relaxed))
    }

    pub fn set_volume(&self, volume: f32) {
        if volume.is_finite() {
            self.volume
                .store(volume.clamp(0.0, MAX_VOLUME).to_bits(), Ordering::Relaxed);
        }
    }

    pub fn volume(&self) -> f32 {
        f32::from_bits(self.volume.load(Ordering::Relaxed))
    }

    /// Audio thread: count frames actually delivered from decoded audio (not silence).
    #[inline]
    pub fn advance_played(&self, frames: u64) {
        self.played_frames.fetch_add(frames, Ordering::Release);
    }

    /// Control thread: seek / track change.
    pub fn set_played_frames(&self, frames: u64) {
        self.played_frames.store(frames, Ordering::Release);
    }

    pub fn played_frames(&self) -> u64 {
        self.played_frames.load(Ordering::Acquire)
    }

    pub fn position_secs(&self, sample_rate: u32) -> f64 {
        self.played_frames() as f64 / f64::from(sample_rate.max(1))
    }
}

// ---------------------------------------------------------------------------
// RT processor: EQ -> harmonic exciter -> volume -> soft limiter
// ---------------------------------------------------------------------------

pub struct DspProcessor {
    channels: usize,
    eq_reader: TripleReader<EqState>,
    eq_state: [[BiquadState; EQ_BANDS]; MAX_CHANNELS],
    hpf_coeffs: BiquadCoeffs,
    hpf_state: [BiquadState; MAX_CHANNELS],
    bias_offset: f64,
    control: Arc<DspControl>,
    mix: f64,
    volume: f64,
}

#[inline(always)]
fn fast_tanh(x: f64) -> f64 {
    let x = x.clamp(-3.0, 3.0);
    let x2 = x * x;
    x * (27.0 + x2) / (27.0 + 9.0 * x2)
}

#[inline(always)]
fn soft_limit(x: f64) -> f64 {
    if !x.is_finite() {
        return 0.0;
    }
    let a = x.abs();
    if a <= LIMIT_KNEE {
        return x;
    }
    let headroom = LIMIT_CEIL - LIMIT_KNEE;
    let y = LIMIT_KNEE + headroom * fast_tanh((a - LIMIT_KNEE) / headroom);
    y.min(LIMIT_CEIL).copysign(x)
}

impl DspProcessor {
    fn new(
        sample_rate: f64,
        channels: usize,
        eq_reader: TripleReader<EqState>,
        control: Arc<DspControl>,
    ) -> Self {
        let mix = f64::from(control.exciter_mix());
        let volume = f64::from(control.volume());
        Self {
            channels,
            eq_reader,
            eq_state: [[BiquadState::default(); EQ_BANDS]; MAX_CHANNELS],
            hpf_coeffs: BiquadCoeffs::high_pass(sample_rate, EXCITER_HPF_HZ, FRAC_1_SQRT_2),
            hpf_state: [BiquadState::default(); MAX_CHANNELS],
            bias_offset: fast_tanh(EXCITER_DRIVE * EXCITER_BIAS),
            control,
            mix,
            volume,
        }
    }

    pub fn channels(&self) -> usize {
        self.channels
    }

    /// Real-time safe: no allocation, no locks, no I/O, no panics.
    /// `buf` is interleaved; `valid_frames` is the number of leading frames that carry real
    /// decoded audio (the rest is silence on underrun) and advances the lyric-sync clock.
    pub fn process(&mut self, buf: &mut [f32], valid_frames: usize) {
        let ch = self.channels;
        let frames = buf.len() / ch.max(1);
        if frames == 0 {
            return;
        }

        let eq = self.eq_reader.read();
        let target_mix = f64::from(self.control.exciter_mix());
        let target_vol = f64::from(self.control.volume());
        let inv_frames = 1.0 / frames as f64;
        let mix_step = (target_mix - self.mix) * inv_frames;
        let vol_step = (target_vol - self.volume) * inv_frames;
        let mut mix = self.mix;
        let mut vol = self.volume;

        for frame in buf.chunks_exact_mut(ch) {
            mix += mix_step;
            vol += vol_step;
            for ((bands, hpf), sample) in self
                .eq_state
                .iter_mut()
                .zip(self.hpf_state.iter_mut())
                .zip(frame.iter_mut())
            {
                let mut x = if sample.is_finite() { f64::from(*sample) } else { 0.0 };

                for (band, (k, st)) in eq.coeffs.iter().zip(bands.iter_mut()).enumerate() {
                    if (eq.active >> band) & 1 == 0 {
                        continue;
                    }
                    x = st.tick(k, x);
                }

                let high = hpf.tick(&self.hpf_coeffs, x);
                let harmonics =
                    (fast_tanh(EXCITER_DRIVE * (high + EXCITER_BIAS)) - self.bias_offset) / EXCITER_DRIVE;
                let y = (x + mix * harmonics) * vol;
                *sample = soft_limit(y) as f32;
            }
        }

        self.mix = target_mix;
        self.volume = target_vol;
        for st in self.eq_state.iter_mut().flatten() {
            st.flush_denormals();
        }
        for st in self.hpf_state.iter_mut() {
            st.flush_denormals();
        }
        self.control.advance_played(valid_frames.min(frames) as u64);
    }
}

// ---------------------------------------------------------------------------
// Assembly
// ---------------------------------------------------------------------------

fn validate_sample_rate(sample_rate: u32) -> Result<f64> {
    if (8_000..=768_000).contains(&sample_rate) {
        Ok(f64::from(sample_rate))
    } else {
        Err(ZaxyError::InvalidArgument(format!("unsupported sample rate {sample_rate}")))
    }
}

pub struct Dsp {
    pub processor: DspProcessor,
    pub eq: EqController,
    pub control: Arc<DspControl>,
}

impl Dsp {
    pub fn new(sample_rate: u32, channels: usize) -> Result<Self> {
        let sr = validate_sample_rate(sample_rate)?;
        if channels == 0 || channels > MAX_CHANNELS {
            return Err(ZaxyError::InvalidArgument(format!(
                "channel count must be 1..={MAX_CHANNELS}, got {channels}"
            )));
        }
        let (writer, reader) = triple_buffer(EqState::IDENTITY);
        let control = DspControl::new_shared();
        let processor = DspProcessor::new(sr, channels, reader, Arc::clone(&control));
        let eq = EqController {
            writer,
            gains_db: [0.0; EQ_BANDS],
            enabled: true,
            sample_rate: sr,
        };
        Ok(Self { processor, eq, control })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limiter_never_exceeds_ceiling() -> Result<()> {
        let mut dsp = Dsp::new(48_000, 2)?;
        let mut buf = vec![4.0_f32; 2048];
        dsp.processor.process(&mut buf, 1024);
        assert!(buf.iter().all(|s| s.abs() <= 0.9886));
        assert_eq!(dsp.control.played_frames(), 1024);
        Ok(())
    }

    #[test]
    fn triple_buffer_delivers_latest() {
        let (mut w, mut r) = triple_buffer(0u32);
        w.publish(1);
        w.publish(2);
        assert_eq!(*r.read(), 2);
        assert_eq!(*r.read(), 2);
    }

    #[test]
    fn eq_boost_raises_level() -> Result<()> {
        let mut dsp = Dsp::new(48_000, 1)?;
        dsp.eq.set_band_gain(5, 12.0)?;
        let mut buf: Vec<f32> = (0..4800)
            .map(|n| 0.1 * (2.0 * std::f32::consts::PI * 1_000.0 * n as f32 / 48_000.0).sin())
            .collect();
        dsp.processor.process(&mut buf, 4800);
        let peak = buf.iter().skip(2400).fold(0.0_f32, |a, &s| a.max(s.abs()));
        assert!(peak > 0.25);
        Ok(())
    }
}
