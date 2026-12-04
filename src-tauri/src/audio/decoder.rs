//! symphonia decode -> channel map -> rubato sinc resample -> rtrb ring (1.5 s) with a 5 s gapless prefetch.
//! symphonia 0.5 ships no Opus decoder: YTM itag 251 fails with `ZaxyError::Decode(Unsupported)`,
//! so the reconciler must fall back to AAC (itag 140).

use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, TryRecvError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use reqwest::header::{CONTENT_LENGTH, CONTENT_RANGE, RANGE};
use rtrb::Producer;
use rubato::{
    Resampler, SincFixedIn, SincInterpolationParameters, SincInterpolationType, WindowFunction,
};
use symphonia::core::audio::{AudioBufferRef, SampleBuffer, SignalSpec};
use symphonia::core::codecs::{CODEC_TYPE_NULL, Decoder as SymDecoder, DecoderOptions};
use symphonia::core::errors::Error as SymError;
use symphonia::core::formats::{FormatOptions, FormatReader, SeekMode, SeekTo};
use symphonia::core::io::{MediaSource, MediaSourceStream, MediaSourceStreamOptions};
use symphonia::core::meta::MetadataOptions;
use symphonia::core::probe::Hint;
use symphonia::core::units::{Time, TimeBase};
use tokio::runtime::Handle;

use crate::audio::engine::EngineShared;
use crate::error::{Result, ZaxyError};

pub const PREBUFFER_SECS: f64 = 5.0;
pub const MARKER_CAPACITY: usize = 64;
const RESAMPLE_CHUNK: usize = 1024;
const BLOCK_FRAMES: usize = 2048;
const HTTP_CHUNK: u64 = 1 << 20;
const MAX_DECODE_ERRORS: u32 = 64;

// ---------------------------------------------------------------------------
// Public protocol
// ---------------------------------------------------------------------------

pub enum TrackInput {
    File(PathBuf),
    Http { url: String },
    /// Any symphonia-readable byte source (e.g. a librespot `AudioFile` wrapper).
    Source { source: Box<dyn MediaSource>, extension: Option<String> },
}

pub struct TrackRequest {
    pub id: u64,
    pub input: TrackInput,
    pub start_ms: u64,
}

/// Announces, in stream-frame coordinates, where a new track/segment begins in the ring.
#[derive(Clone, Copy, Debug)]
pub struct Marker {
    pub start_frame: u64,
    pub track_id: u64,
    pub offset_frames: u64,
    pub duration_frames: u64,
    pub epoch: u32,
}

pub enum DecoderCmd {
    Play { request: TrackRequest, epoch: u32 },
    Seek { position_ms: u64, epoch: u32 },
    Enqueue(TrackRequest),
    ClearQueue,
    Stop,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum EngineEvent {
    TrackOpened { id: u64, duration_ms: Option<u64> },
    TrackFailed { id: u64, error: String },
    QueueDrained,
}

#[derive(Clone)]
pub struct DecoderParams {
    pub rt: Handle,
    pub client: reqwest::Client,
    pub sample_rate: u32,
    pub channels: usize,
}

// ---------------------------------------------------------------------------
// HTTP range-based MediaSource
// ---------------------------------------------------------------------------

pub struct HttpMediaSource {
    rt: Handle,
    client: reqwest::Client,
    url: String,
    len: u64,
    pos: u64,
    buf: Vec<u8>,
    buf_start: u64,
}

fn parse_total(resp: &reqwest::Response) -> Option<u64> {
    let headers = resp.headers();
    if let Some(total) = headers
        .get(CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.rsplit('/').next())
        .and_then(|t| t.parse::<u64>().ok())
    {
        return Some(total);
    }
    if resp.status() == reqwest::StatusCode::OK {
        return headers
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok());
    }
    None
}

impl HttpMediaSource {
    pub fn open(rt: Handle, client: reqwest::Client, url: String) -> Result<Self> {
        let (total, body) = rt.block_on(async {
            let resp = client
                .get(&url)
                .header(RANGE, format!("bytes=0-{}", HTTP_CHUNK - 1))
                .send()
                .await?
                .error_for_status()?;
            let total = parse_total(&resp);
            let body = resp.bytes().await?;
            Ok::<_, reqwest::Error>((total, body))
        })?;
        let len = total.unwrap_or(body.len() as u64);
        Ok(Self { rt, client, url, len, pos: 0, buf: body.to_vec(), buf_start: 0 })
    }

    fn fetch(&mut self, start: u64) -> io::Result<()> {
        let end = (start + HTTP_CHUNK - 1).min(self.len.saturating_sub(1));
        let mut last_error = None;
        for attempt in 0..3u64 {
            let result = self.rt.block_on(async {
                let resp = self
                    .client
                    .get(&self.url)
                    .header(RANGE, format!("bytes={start}-{end}"))
                    .send()
                    .await?
                    .error_for_status()?;
                let full = resp.status() == reqwest::StatusCode::OK;
                let bytes = resp.bytes().await?;
                Ok::<_, reqwest::Error>((full, bytes))
            });
            match result {
                Ok((full, bytes)) => {
                    self.buf = bytes.to_vec();
                    self.buf_start = if full { 0 } else { start };
                    return Ok(());
                }
                Err(e) => {
                    last_error = Some(e);
                    thread::sleep(Duration::from_millis(250 * (attempt + 1)));
                }
            }
        }
        Err(io::Error::other(
            last_error.map_or_else(|| "http fetch failed".to_owned(), |e| e.to_string()),
        ))
    }
}

impl Read for HttpMediaSource {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.len || out.is_empty() {
            return Ok(0);
        }
        let window_end = self.buf_start + self.buf.len() as u64;
        if self.pos < self.buf_start || self.pos >= window_end {
            self.fetch(self.pos)?;
        }
        let offset = usize::try_from(self.pos - self.buf_start).unwrap_or(usize::MAX);
        let available = self.buf.get(offset..).unwrap_or(&[]);
        let n = available.len().min(out.len());
        if n == 0 {
            return Ok(0);
        }
        for (dst, src) in out.iter_mut().zip(available.iter().take(n)) {
            *dst = *src;
        }
        self.pos += n as u64;
        Ok(n)
    }
}

impl Seek for HttpMediaSource {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        let target = match from {
            SeekFrom::Start(n) => Some(n),
            SeekFrom::Current(d) => self.pos.checked_add_signed(d),
            SeekFrom::End(d) => self.len.checked_add_signed(d),
        };
        match target {
            Some(p) => {
                self.pos = p;
                Ok(p)
            }
            None => Err(io::Error::new(io::ErrorKind::InvalidInput, "seek before start")),
        }
    }
}

impl MediaSource for HttpMediaSource {
    fn is_seekable(&self) -> bool {
        true
    }
    fn byte_len(&self) -> Option<u64> {
        Some(self.len)
    }
}

// ---------------------------------------------------------------------------
// Channel mapping / resampling state
// ---------------------------------------------------------------------------

fn map_channels(src: &[f32], src_ch: usize, dst_ch: usize, out: &mut Vec<f32>) {
    out.clear();
    if src_ch == 0 || dst_ch == 0 {
        return;
    }
    if src_ch == dst_ch {
        out.extend_from_slice(src);
        return;
    }
    for frame in src.chunks_exact(src_ch) {
        let at = |i: usize| frame.get(i).copied().unwrap_or(0.0);
        if src_ch == 1 {
            out.extend(std::iter::repeat_n(at(0), dst_ch));
        } else if dst_ch == 1 {
            out.push(frame.iter().sum::<f32>() / src_ch as f32);
        } else if dst_ch == 2 && src_ch >= 3 {
            let centre = at(2) * 0.707;
            out.push((at(0) + centre) * 0.586);
            out.push((at(1) + centre) * 0.586);
        } else {
            out.extend((0..dst_ch).map(at));
        }
    }
}

struct OutState {
    skip: usize,
    produced: u64,
}

fn emit(os: &mut OutState, wave: &[Vec<f32>], out: &mut Vec<f32>, limit: Option<u64>) {
    let frames = wave.first().map_or(0, Vec::len);
    let before = os.produced;
    os.produced += frames as u64;
    let start = os.skip.min(frames);
    os.skip -= start;
    let end = match limit {
        Some(l) => frames.min(usize::try_from(l.saturating_sub(before)).unwrap_or(usize::MAX)),
        None => frames,
    };
    for i in start..end {
        out.extend(wave.iter().map(|c| c.get(i).copied().unwrap_or(0.0)));
    }
}

struct SrcState {
    rate: u32,
    channels: usize,
    dst_ch: usize,
    ratio: f64,
    delay: usize,
    buf: SampleBuffer<f32>,
    mapped: Vec<f32>,
    resampler: Option<SincFixedIn<f32>>,
    acc: Vec<Vec<f32>>,
    os: OutState,
    fed: u64,
}

impl SrcState {
    fn new(spec: SignalSpec, capacity: u64, dst_rate: u32, dst_ch: usize) -> Result<Self> {
        if spec.rate == 0 {
            return Err(ZaxyError::UnsupportedFormat("zero sample rate".into()));
        }
        let ratio = f64::from(dst_rate) / f64::from(spec.rate);
        let (resampler, delay) = if spec.rate == dst_rate {
            (None, 0)
        } else {
            let params = SincInterpolationParameters {
                sinc_len: 128,
                f_cutoff: 0.95,
                oversampling_factor: 128,
                interpolation: SincInterpolationType::Cubic,
                window: WindowFunction::BlackmanHarris2,
            };
            let rs = SincFixedIn::<f32>::new(ratio, 1.0, params, RESAMPLE_CHUNK, dst_ch)?;
            let delay = rs.output_delay();
            (Some(rs), delay)
        };
        Ok(Self {
            rate: spec.rate,
            channels: spec.channels.count(),
            dst_ch,
            ratio,
            delay,
            buf: SampleBuffer::new(capacity, spec),
            mapped: Vec::new(),
            resampler,
            acc: vec![Vec::new(); dst_ch],
            os: OutState { skip: delay, produced: 0 },
            fed: 0,
        })
    }

    fn reset(&mut self) {
        if let Some(rs) = self.resampler.as_mut() {
            rs.reset();
        }
        self.acc.iter_mut().for_each(Vec::clear);
        self.os = OutState { skip: self.delay, produced: 0 };
        self.fed = 0;
    }

    fn process_mapped(&mut self, out: &mut Vec<f32>) -> Result<()> {
        let frames = self.mapped.len() / self.dst_ch;
        self.fed += frames as u64;
        let Some(rs) = self.resampler.as_mut() else {
            out.extend_from_slice(&self.mapped);
            return Ok(());
        };
        for frame in self.mapped.chunks_exact(self.dst_ch) {
            for (chan, &s) in self.acc.iter_mut().zip(frame) {
                chan.push(s);
            }
        }
        loop {
            let need = rs.input_frames_next();
            if self.acc.first().map_or(0, Vec::len) < need {
                break;
            }
            let wave = {
                let inputs: Vec<&[f32]> =
                    self.acc.iter().map(|c| c.get(..need).unwrap_or(&[])).collect();
                rs.process(&inputs, None)?
            };
            for chan in &mut self.acc {
                chan.copy_within(need.., 0);
                chan.truncate(chan.len() - need);
            }
            emit(&mut self.os, &wave, out, None);
        }
        Ok(())
    }

    /// Flush the filter tail and trim to the exact expected length (sample-accurate gapless).
    fn flush(&mut self, out: &mut Vec<f32>) -> Result<()> {
        let Some(rs) = self.resampler.as_mut() else {
            return Ok(());
        };
        let expected = (self.fed as f64 * self.ratio).round() as u64;
        let limit = self.delay as u64 + expected;
        let mut first = true;
        for _ in 0..8 {
            if self.os.produced >= limit {
                break;
            }
            let remaining = self.acc.first().map_or(0, Vec::len);
            let wave = if first && remaining > 0 {
                rs.process_partial(Some(self.acc.as_slice()), None)?
            } else {
                rs.process_partial(None::<&[Vec<f32>]>, None)?
            };
            first = false;
            emit(&mut self.os, &wave, out, Some(limit));
        }
        self.acc.iter_mut().for_each(Vec::clear);
        Ok(())
    }
}

fn ingest(
    decoded: AudioBufferRef<'_>,
    state: &mut Option<SrcState>,
    dst_rate: u32,
    dst_ch: usize,
    skip_src: &mut u64,
    out: &mut Vec<f32>,
) -> Result<()> {
    let spec = *decoded.spec();
    let channels = spec.channels.count();
    let capacity = decoded.capacity();
    if channels == 0 {
        return Ok(());
    }
    if state.is_none() {
        *state = Some(SrcState::new(spec, capacity as u64, dst_rate, dst_ch)?);
    }
    let Some(s) = state.as_mut() else {
        return Ok(());
    };
    if s.channels != channels || s.rate != spec.rate {
        return Err(ZaxyError::UnsupportedFormat("mid-stream format change".into()));
    }
    if s.buf.capacity() < capacity * channels {
        s.buf = SampleBuffer::new(capacity as u64, spec);
    }
    s.buf.copy_interleaved_ref(decoded);
    let samples = s.buf.samples();
    let frames = samples.len() / channels;
    let skip = usize::try_from(*skip_src).unwrap_or(usize::MAX).min(frames);
    *skip_src -= skip as u64;
    let usable = samples.get(skip * channels..).unwrap_or(&[]);
    map_channels(usable, channels, s.dst_ch, &mut s.mapped);
    s.process_mapped(out)
}

// ---------------------------------------------------------------------------
// Active track
// ---------------------------------------------------------------------------

enum Status {
    Data,
    End,
}

struct ActiveTrack {
    id: u64,
    format: Box<dyn FormatReader>,
    decoder: Box<dyn SymDecoder>,
    stream_id: u32,
    time_base: Option<TimeBase>,
    rate_hint: u32,
    dst_rate: u32,
    dst_ch: usize,
    src: Option<SrcState>,
    duration_frames: u64,
    position_frames: u64,
    start_frames: u64,
    skip_src: u64,
    eof: bool,
    flushed: bool,
}

impl ActiveTrack {
    fn seek(&mut self, ms: u64) -> Result<()> {
        let time = Time::new(ms / 1000, f64::from((ms % 1000) as u32) / 1000.0);
        let seeked = self.format.seek(
            SeekMode::Accurate,
            SeekTo::Time { time, track_id: Some(self.stream_id) },
        )?;
        self.decoder.reset();
        let delta = seeked.required_ts.saturating_sub(seeked.actual_ts);
        self.skip_src = match (self.time_base, self.rate_hint) {
            (Some(tb), rate) if rate > 0 => {
                let t = tb.calc_time(delta);
                ((t.seconds as f64 + t.frac) * f64::from(rate)) as u64
            }
            _ => delta,
        };
        if let Some(s) = self.src.as_mut() {
            s.reset();
        }
        self.eof = false;
        self.flushed = false;
        self.start_frames = ms * u64::from(self.dst_rate) / 1000;
        self.position_frames = self.start_frames;
        Ok(())
    }

    fn finish(&mut self, out: &mut Vec<f32>) -> Result<Status> {
        if self.flushed {
            return Ok(Status::End);
        }
        self.flushed = true;
        let before = out.len();
        if let Some(s) = self.src.as_mut() {
            s.flush(out)?;
        }
        self.position_frames += ((out.len() - before) / self.dst_ch) as u64;
        Ok(if out.is_empty() { Status::End } else { Status::Data })
    }

    /// Appends device-rate, device-channel interleaved samples to `out`.
    fn next_block(&mut self, out: &mut Vec<f32>) -> Result<Status> {
        let mut errors = 0u32;
        loop {
            if self.eof {
                return self.finish(out);
            }
            let packet = match self.format.next_packet() {
                Ok(p) => p,
                Err(SymError::IoError(e)) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    self.eof = true;
                    continue;
                }
                Err(SymError::ResetRequired) => {
                    self.eof = true;
                    continue;
                }
                Err(e) => return Err(e.into()),
            };
            if packet.track_id() != self.stream_id {
                continue;
            }
            match self.decoder.decode(&packet) {
                Ok(decoded) => {
                    errors = 0;
                    let before = out.len();
                    ingest(
                        decoded,
                        &mut self.src,
                        self.dst_rate,
                        self.dst_ch,
                        &mut self.skip_src,
                        out,
                    )?;
                    self.position_frames += ((out.len() - before) / self.dst_ch) as u64;
                }
                Err(SymError::DecodeError(_) | SymError::IoError(_)) => {
                    errors += 1;
                    if errors > MAX_DECODE_ERRORS {
                        return Err(ZaxyError::UnsupportedFormat("too many corrupt packets".into()));
                    }
                }
                Err(e) => return Err(e.into()),
            }
            if out.len() >= BLOCK_FRAMES * self.dst_ch {
                return Ok(Status::Data);
            }
        }
    }
}

fn open_track(request: TrackRequest, ctx: &DecoderParams) -> Result<ActiveTrack> {
    let TrackRequest { id, input, start_ms } = request;
    let (source, extension): (Box<dyn MediaSource>, Option<String>) = match input {
        TrackInput::File(path) => {
            let ext = path.extension().and_then(|e| e.to_str()).map(str::to_owned);
            (Box::new(File::open(&path)?), ext)
        }
        TrackInput::Http { url } => (
            Box::new(HttpMediaSource::open(ctx.rt.clone(), ctx.client.clone(), url)?),
            None,
        ),
        TrackInput::Source { source, extension } => (source, extension),
    };
    let mut hint = Hint::new();
    if let Some(ext) = extension.as_deref() {
        hint.with_extension(ext);
    }
    let mss = MediaSourceStream::new(source, MediaSourceStreamOptions::default());
    let format_opts = FormatOptions { enable_gapless: true, ..Default::default() };
    let probed = symphonia::default::get_probe().format(
        &hint,
        mss,
        &format_opts,
        &MetadataOptions::default(),
    )?;
    let format = probed.format;
    let (stream_id, params) = {
        let track = format
            .tracks()
            .iter()
            .find(|t| t.codec_params.codec != CODEC_TYPE_NULL)
            .ok_or_else(|| ZaxyError::UnsupportedFormat("no decodable audio track".into()))?;
        (track.id, track.codec_params.clone())
    };
    let decoder = symphonia::default::get_codecs().make(&params, &DecoderOptions::default())?;
    let duration_frames = match (params.n_frames, params.sample_rate) {
        (Some(n), Some(r)) if r > 0 => n * u64::from(ctx.sample_rate) / u64::from(r),
        _ => 0,
    };
    let start_frames = start_ms * u64::from(ctx.sample_rate) / 1000;
    let mut track = ActiveTrack {
        id,
        format,
        decoder,
        stream_id,
        time_base: params.time_base,
        rate_hint: params.sample_rate.unwrap_or(0),
        dst_rate: ctx.sample_rate,
        dst_ch: ctx.channels,
        src: None,
        duration_frames,
        position_frames: start_frames,
        start_frames,
        skip_src: 0,
        eof: false,
        flushed: false,
    };
    if start_ms > 0 {
        track.seek(start_ms)?;
    }
    Ok(track)
}

// ---------------------------------------------------------------------------
// Worker thread
// ---------------------------------------------------------------------------

struct Prepared {
    track: ActiveTrack,
    staged: Vec<f32>,
}

struct Prefetch {
    id: u64,
    handle: JoinHandle<Result<Prepared>>,
}

pub fn spawn_decoder(
    params: DecoderParams,
    rx: Receiver<DecoderCmd>,
    events: Sender<EngineEvent>,
    producer: Producer<f32>,
    markers: Producer<Marker>,
    shared: Arc<EngineShared>,
) -> Result<JoinHandle<()>> {
    let worker = DecoderWorker {
        params,
        rx,
        events,
        producer,
        markers,
        shared,
        queue: VecDeque::new(),
        current: None,
        prefetch: None,
        flush_cmds: VecDeque::new(),
        written_frames: 0,
        epoch: 0,
        block: Vec::new(),
        idle_announced: false,
    };
    Ok(thread::Builder::new().name("zaxy-decoder".into()).spawn(move || worker.run())?)
}

struct DecoderWorker {
    params: DecoderParams,
    rx: Receiver<DecoderCmd>,
    events: Sender<EngineEvent>,
    producer: Producer<f32>,
    markers: Producer<Marker>,
    shared: Arc<EngineShared>,
    queue: VecDeque<TrackRequest>,
    current: Option<ActiveTrack>,
    prefetch: Option<Prefetch>,
    flush_cmds: VecDeque<DecoderCmd>,
    written_frames: u64,
    epoch: u32,
    block: Vec<f32>,
    idle_announced: bool,
}

impl DecoderWorker {
    fn run(mut self) {
        loop {
            self.poll_commands();
            if self.apply_flush_commands() {
                return;
            }
            if !self.step() {
                match self.rx.recv_timeout(Duration::from_millis(20)) {
                    Ok(cmd) => self.accept(cmd),
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => return,
                }
            }
        }
    }

    fn accept(&mut self, cmd: DecoderCmd) {
        match cmd {
            DecoderCmd::Enqueue(request) => self.queue.push_back(request),
            DecoderCmd::ClearQueue => {
                self.queue.clear();
                self.prefetch = None;
            }
            other => self.flush_cmds.push_back(other),
        }
    }

    fn poll_commands(&mut self) {
        loop {
            match self.rx.try_recv() {
                Ok(cmd) => self.accept(cmd),
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    self.flush_cmds.push_back(DecoderCmd::Stop);
                    break;
                }
            }
        }
    }

    /// Returns true when the worker must exit.
    fn apply_flush_commands(&mut self) -> bool {
        while let Some(cmd) = self.flush_cmds.pop_front() {
            match cmd {
                DecoderCmd::Stop => return true,
                DecoderCmd::Play { request, epoch } => {
                    self.queue.clear();
                    self.prefetch = None;
                    self.current = None;
                    self.epoch = epoch;
                    self.start_track(request);
                }
                DecoderCmd::Seek { position_ms, epoch } => {
                    self.epoch = epoch;
                    self.seek_current(position_ms);
                }
                DecoderCmd::Enqueue(_) | DecoderCmd::ClearQueue => {}
            }
        }
        false
    }

    fn start_track(&mut self, request: TrackRequest) {
        let id = request.id;
        match open_track(request, &self.params) {
            Ok(track) => self.begin(track),
            Err(e) => {
                let _ = self.events.send(EngineEvent::TrackFailed { id, error: e.to_string() });
            }
        }
    }

    fn seek_current(&mut self, position_ms: u64) {
        let Some(mut track) = self.current.take() else {
            return;
        };
        if let Err(e) = track.seek(position_ms) {
            let _ = self.events.send(EngineEvent::TrackFailed { id: track.id, error: e.to_string() });
        }
        let marker = Marker {
            start_frame: self.written_frames,
            track_id: track.id,
            offset_frames: track.position_frames,
            duration_frames: track.duration_frames,
            epoch: self.epoch,
        };
        self.push_marker(marker);
        self.current = Some(track);
    }

    fn begin(&mut self, track: ActiveTrack) {
        self.idle_announced = false;
        self.shared.decoder_idle.store(false, Ordering::Release);
        self.shared.finished.store(false, Ordering::Release);
        let marker = Marker {
            start_frame: self.written_frames,
            track_id: track.id,
            offset_frames: track.start_frames,
            duration_frames: track.duration_frames,
            epoch: self.epoch,
        };
        self.push_marker(marker);
        let duration_ms = if track.duration_frames > 0 {
            Some(track.duration_frames * 1000 / u64::from(self.params.sample_rate.max(1)))
        } else {
            None
        };
        let _ = self.events.send(EngineEvent::TrackOpened { id: track.id, duration_ms });
        self.current = Some(track);
    }

    fn push_marker(&mut self, marker: Marker) {
        while self.markers.push(marker).is_err() {
            self.poll_commands();
            if !self.flush_cmds.is_empty() {
                return;
            }
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Writes whole frames into the ring; returns true if interrupted by a pending flush command.
    fn write_samples(&mut self, mut samples: &[f32]) -> bool {
        let ch = self.params.channels;
        while !samples.is_empty() {
            self.poll_commands();
            if !self.flush_cmds.is_empty() {
                return true;
            }
            let n = (self.producer.slots().min(samples.len()) / ch) * ch;
            if n == 0 {
                thread::sleep(Duration::from_millis(2));
                continue;
            }
            if let Ok(mut chunk) = self.producer.write_chunk(n) {
                let (first, second) = chunk.as_mut_slices();
                let (head, tail) = samples.split_at(n);
                let split = first.len().min(head.len());
                let (h1, h2) = head.split_at(split);
                for (d, s) in first.iter_mut().zip(h1) {
                    *d = *s;
                }
                for (d, s) in second.iter_mut().zip(h2) {
                    *d = *s;
                }
                chunk.commit_all();
                self.written_frames += (n / ch) as u64;
                samples = tail;
            }
        }
        false
    }

    fn take_prefetched(&mut self) -> Option<Prepared> {
        let pending = self.prefetch.take()?;
        match pending.handle.join() {
            Ok(Ok(prepared)) => Some(prepared),
            Ok(Err(e)) => {
                let _ = self
                    .events
                    .send(EngineEvent::TrackFailed { id: pending.id, error: e.to_string() });
                None
            }
            Err(_) => {
                let _ = self.events.send(EngineEvent::TrackFailed {
                    id: pending.id,
                    error: "prefetch thread panicked".into(),
                });
                None
            }
        }
    }

    fn spawn_prefetch(&self, request: TrackRequest) -> Option<Prefetch> {
        let id = request.id;
        let ctx = self.params.clone();
        let target = (PREBUFFER_SECS * f64::from(ctx.sample_rate)) as usize * ctx.channels;
        let spawned = thread::Builder::new().name("zaxy-prefetch".into()).spawn(
            move || -> Result<Prepared> {
                let mut track = open_track(request, &ctx)?;
                let mut staged = Vec::with_capacity(target);
                let mut block = Vec::new();
                while staged.len() < target {
                    block.clear();
                    match track.next_block(&mut block)? {
                        Status::Data => staged.extend_from_slice(&block),
                        Status::End => break,
                    }
                }
                Ok(Prepared { track, staged })
            },
        );
        match spawned {
            Ok(handle) => Some(Prefetch { id, handle }),
            Err(e) => {
                let _ = self.events.send(EngineEvent::TrackFailed { id, error: e.to_string() });
                None
            }
        }
    }

    fn maybe_start_prefetch(&mut self) {
        if self.prefetch.is_some() || self.queue.is_empty() {
            return;
        }
        let Some(track) = self.current.as_ref() else {
            return;
        };
        let rate = u64::from(self.params.sample_rate);
        let near_end = if track.duration_frames > 0 {
            track.position_frames + (PREBUFFER_SECS * rate as f64) as u64 >= track.duration_frames
        } else {
            track.position_frames >= 10 * rate
        };
        if !near_end {
            return;
        }
        if let Some(request) = self.queue.pop_front() {
            self.prefetch = self.spawn_prefetch(request);
        }
    }

    /// One unit of work; returns false when idle.
    fn step(&mut self) -> bool {
        if self.current.is_none() {
            if let Some(Prepared { track, staged }) = self.take_prefetched() {
                self.begin(track);
                let _ = self.write_samples(&staged);
                return true;
            }
            if let Some(request) = self.queue.pop_front() {
                self.start_track(request);
                return true;
            }
            if !self.idle_announced {
                self.idle_announced = true;
                self.shared.decoder_idle.store(true, Ordering::Release);
                let _ = self.events.send(EngineEvent::QueueDrained);
            }
            return false;
        }
        self.maybe_start_prefetch();
        let Some(mut track) = self.current.take() else {
            return false;
        };
        let mut block = std::mem::take(&mut self.block);
        block.clear();
        match track.next_block(&mut block) {
            Ok(Status::Data) => {
                let _ = self.write_samples(&block);
                self.current = Some(track);
            }
            Ok(Status::End) => {}
            Err(e) => {
                let _ = self.events.send(EngineEvent::TrackFailed { id: track.id, error: e.to_string() });
            }
        }
        self.block = block;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use symphonia::core::audio::Channels;

    #[test]
    fn mono_to_stereo_duplicates() {
        let mut out = Vec::new();
        map_channels(&[0.5, -0.5], 1, 2, &mut out);
        assert_eq!(out, [0.5, 0.5, -0.5, -0.5]);
    }

    #[test]
    fn resample_preserves_duration() -> Result<()> {
        let spec = SignalSpec::new(44_100, Channels::FRONT_LEFT | Channels::FRONT_RIGHT);
        let mut state = SrcState::new(spec, 4096, 48_000, 2)?;
        let mut out = Vec::new();
        state.mapped = vec![0.1; 44_100 * 2];
        state.process_mapped(&mut out)?;
        state.flush(&mut out)?;
        let frames = (out.len() / 2) as i64;
        assert!((frames - 48_000).abs() <= 1);
        Ok(())
    }
}
