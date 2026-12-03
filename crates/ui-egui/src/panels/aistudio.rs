//! AI Studio (this fork only): sends the selected photos to the local AI Studio service
//! (http://127.0.0.1:8765, on the same Mac) with a wish, follows the job, shows the assistant's reply for the
//! active photo, takes a comment for it, and imports the finished photos into the library next to their originals.
//!
//! Commands (so the CLI and the control channel can do what the panel does):
//! - `aistudio.process {brief, style?, ids?}`: start a job for the selected photos (or `ids`) in one of her
//!   learned looks (`style`: an id from `/api/styles`; "" = her overall look, "none" = neutral).
//! - `aistudio.comment {text, all?}`: a comment on the active photo of the current job.
//! - `aistudio.status`: the current job, as the service reports it.
//! - `aistudio.openResults`: reveal the job's result folder in Finder.
//!
//! The network work runs on a background thread; the UI only reads the shared state.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use lightcraft_catalog::PhotoId;
use serde_json::{Value, json};

use crate::LightcraftApp;
use crate::theme::Tokens;

const HOST: &str = "127.0.0.1:8765";
const POLL: Duration = Duration::from_secs(3);

#[derive(Default)]
struct Studio {
    brief: String,
    comment: String,
    comment_all: bool,
    /// The job being followed and its last state from the service.
    job_id: Option<String>,
    job: Option<Value>,
    /// A request is on its way (start, comment).
    busy: bool,
    error: Option<String>,
    last_poll: Option<Instant>,
    polling: bool,
    /// Result file -> the version imported, so a photo fixed again is imported again.
    imported: HashMap<String, u64>,
    /// Her learned looks from the service: (id, title); "" = her overall look.
    styles: Vec<(String, String)>,
    styles_asked: bool,
    style: String,
    /// Note for the developer (what she did not like / what is missing).
    feedback: String,
    feedback_sent: bool,
    /// Microphone: the field being dictated into, and the field whose recording is being transcribed.
    recording: Option<Field>,
    transcribing: Option<Field>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Field {
    Brief,
    Comment,
    Feedback,
}

fn field_text(s: &mut Studio, f: Field) -> &mut String {
    match f {
        Field::Brief => &mut s.brief,
        Field::Comment => &mut s.comment,
        Field::Feedback => &mut s.feedback,
    }
}

fn state() -> &'static Arc<Mutex<Studio>> {
    static S: OnceLock<Arc<Mutex<Studio>>> = OnceLock::new();
    S.get_or_init(|| Arc::new(Mutex::new(Studio::default())))
}

fn with<R>(f: impl FnOnce(&mut Studio) -> R) -> R {
    let mut g = match state().lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    f(&mut g)
}

// ------------------------------------------------------------------ HTTP (plain, loopback only)
fn encode(s: &str) -> String {
    let mut o = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            o.push(b as char);
        } else {
            o.push_str(&format!("%{b:02X}"));
        }
    }
    o
}

fn request(method: &str, path: &str, form: &[(&str, &str)]) -> Result<Value, String> {
    let body = form.iter().map(|(k, v)| format!("{}={}", encode(k), encode(v))).collect::<Vec<_>>().join("&");
    request_raw(method, path, "application/x-www-form-urlencoded", body.as_bytes(), 60)
}

fn request_raw(method: &str, path: &str, kind: &str, body: &[u8], timeout_s: u64) -> Result<Value, String> {
    let mut s = TcpStream::connect(HOST).map_err(|_| "AI Студия не отвечает (сервис на этом Mac не запущен)".to_string())?;
    let _ = s.set_read_timeout(Some(Duration::from_secs(timeout_s)));
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: {HOST}\r\nConnection: close\r\nContent-Type: {kind}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    s.write_all(head.as_bytes()).and_then(|_| s.write_all(body)).map_err(|e| e.to_string())?;
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).map_err(|e| e.to_string())?;
    let text = String::from_utf8_lossy(&raw);
    let (head, body) = text.split_once("\r\n\r\n").ok_or("пустой ответ AI Студии")?;
    let code: u16 = head.split_whitespace().nth(1).and_then(|c| c.parse().ok()).unwrap_or(0);
    let v: Value = serde_json::from_str(body.trim()).unwrap_or(Value::Null);
    if !(200..300).contains(&code) {
        let detail = v.get("detail").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| format!("ошибка {code}"));
        return Err(detail);
    }
    Ok(v)
}

fn spawn(ctx: &egui::Context, work: impl FnOnce() -> Result<(), String> + Send + 'static) {
    let ctx = ctx.clone();
    std::thread::spawn(move || {
        let r = work();
        with(|s| {
            s.busy = false;
            if let Err(e) = r {
                s.error = Some(e);
            }
        });
        ctx.request_repaint();
    });
}

fn poll(ctx: &egui::Context) {
    let due = with(|s| {
        let due = s.job_id.is_some() && !s.polling && s.last_poll.is_none_or(|t| t.elapsed() >= POLL);
        if due {
            s.polling = true;
            s.last_poll = Some(Instant::now());
        }
        s.job_id.clone().filter(|_| due)
    });
    let Some(id) = due else { return };
    let ctx2 = ctx.clone();
    std::thread::spawn(move || {
        let r = request("GET", &format!("/api/jobs/{}", encode(&id)), &[]);
        with(|s| {
            s.polling = false;
            match r {
                Ok(v) => {
                    s.job = Some(v);
                    s.error = None;
                }
                Err(e) => s.error = Some(e),
            }
        });
        ctx2.request_repaint_after(POLL);
    });
}

// ------------------------------------------------------------------ helpers over the library
fn file_of(app: &LightcraftApp, id: PhotoId) -> Option<PathBuf> {
    let p = app.session.catalog.photo(id)?;
    match &p.source {
        lightcraft_catalog::Source::File { path } => Some(PathBuf::from(path)),
        _ => None,
    }
}

fn id_of_path(app: &LightcraftApp, file: &str) -> Option<PhotoId> {
    app.session.catalog.photos().find(|p| matches!(&p.source, lightcraft_catalog::Source::File { path } if path == file)).map(|p| p.id)
}

fn job_running(job: &Value) -> bool {
    !matches!(job.get("status").and_then(Value::as_str), Some("done") | Some("error"))
        || job.get("photos").and_then(Value::as_object).is_some_and(|ps| ps.values().any(|p| p.get("status").and_then(Value::as_str) != Some("done") && p.get("status").and_then(Value::as_str) != Some("error")))
}

/// The finished photos not yet in the library (or fixed since): imported next to their originals.
fn import_finished(app: &mut LightcraftApp) {
    let todo: Vec<(String, u64)> = with(|s| {
        let Some(job) = &s.job else { return Vec::new() };
        let out = job.get("out_dir").and_then(Value::as_str).unwrap_or_default().to_string();
        let mut v = Vec::new();
        for (name, p) in job.get("photos").and_then(Value::as_object).into_iter().flatten() {
            if p.get("status").and_then(Value::as_str) != Some("done") {
                continue;
            }
            let ver = p.get("version").and_then(Value::as_u64).unwrap_or(1);
            let stem = name.rsplit_once('.').map_or(name.as_str(), |(a, _)| a);
            let file = format!("{out}/{stem}.jpg");
            if s.imported.get(&file) != Some(&ver) {
                v.push((file, ver));
            }
        }
        v
    });
    for (file, ver) in todo {
        if !std::path::Path::new(&file).exists() {
            continue;
        }
        // (fixed again after a comment: the same file was rewritten, so the library reads it again)
        let r = match id_of_path(app, &file) {
            Some(id) => app.run("photo.reload", json!({"ids": [id.0]})),
            None => app.run("library.import", json!({"paths": [file.clone()]})),
        };
        if r.is_ok() {
            with(|s| s.imported.insert(file, ver));
        }
    }
}

// ------------------------------------------------------------------ commands
pub(crate) fn command(app: &mut LightcraftApp, id: &str, p: &Value) -> Result<Value, String> {
    let ctx = app.tasks.repaint.clone().unwrap_or_default();
    match id {
        "aistudio.process" => {
            let ids = app.session.targets(p).map_err(|e| e.to_string())?;
            let files: Vec<String> = ids.iter().filter_map(|&i| file_of(app, i)).map(|f| f.to_string_lossy().into_owned()).collect();
            if files.is_empty() {
                return Err("Выберите фото для обработки".into());
            }
            let brief = p.get("brief").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| with(|s| s.brief.clone()));
            let style = p.get("style").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| with(|s| s.style.clone()));
            let n = files.len();
            with(|s| {
                s.busy = true;
                s.error = None;
                s.job = None;
                s.job_id = None;
            });
            spawn(&ctx, move || {
                let v = request("POST", "/api/jobs", &[("files", &files.join("\n")), ("brief", &brief), ("style", &style)])?;
                let jid = v.get("id").and_then(Value::as_str).ok_or("AI Студия не вернула номер задачи")?.to_string();
                with(|s| {
                    s.job_id = Some(jid);
                    s.last_poll = None;
                });
                Ok(())
            });
            app.toast(&ctx, format!("AI Студия: отправлено фото — {n}"));
            Ok(json!({"photos": n}))
        }
        "aistudio.comment" => {
            let text = p.get("text").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| with(|s| s.comment.clone()));
            if text.trim().is_empty() {
                return Err("Напишите комментарий".into());
            }
            let all = p.get("all").and_then(Value::as_bool).unwrap_or_else(|| with(|s| s.comment_all));
            let jid = with(|s| s.job_id.clone()).ok_or("Сначала обработайте фото в AI Студии")?;
            let active = app.session.active().ok_or("Нет выбранного фото")?;
            let name = photo_in_job(app, active).ok_or("Это фото не входит в текущую обработку")?;
            with(|s| {
                s.busy = true;
                s.error = None;
            });
            spawn(&ctx, move || {
                let path = format!("/api/jobs/{}/photos/{}/comment", encode(&jid), encode(&name));
                request("POST", &path, &[("text", &text), ("apply_all", if all { "true" } else { "false" })])?;
                with(|s| {
                    s.comment.clear();
                    s.last_poll = None;
                });
                Ok(())
            });
            Ok(Value::Null)
        }
        "aistudio.feedback" => {
            let text = p.get("text").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| with(|s| s.feedback.clone()));
            if text.trim().is_empty() {
                return Err("Напишите замечание".into());
            }
            let job = with(|s| s.job_id.clone()).unwrap_or_default();
            let photo = app.session.active().and_then(|a| photo_in_job(app, a).or_else(|| file_of(app, a).map(|f| f.to_string_lossy().into_owned()))).unwrap_or_default();
            spawn(&ctx, move || {
                request("POST", "/api/feedback", &[("text", &text), ("source", "lightcraft"), ("job", &job), ("photo", &photo)])?;
                with(|s| {
                    s.feedback.clear();
                    s.feedback_sent = true;
                });
                Ok(())
            });
            Ok(Value::Null)
        }
        "aistudio.status" => Ok(with(|s| s.job.clone()).unwrap_or(Value::Null)),
        "aistudio.openResults" => {
            let out = with(|s| s.job.as_ref().and_then(|j| j.get("out_dir")).and_then(Value::as_str).map(str::to_string)).ok_or("Пока нет результатов")?;
            std::process::Command::new("open").arg(&out).spawn().map_err(|e| e.to_string())?;
            Ok(Value::Null)
        }
        _ => Err(format!("unknown command `{id}`")),
    }
}

/// The active photo's name in the current job: the original itself, or a result imported from the job.
fn photo_in_job(app: &LightcraftApp, id: PhotoId) -> Option<String> {
    let f = file_of(app, id)?;
    with(|s| {
        let job = s.job.as_ref()?;
        let photos = job.get("photos")?.as_object()?;
        let out = job.get("out_dir").and_then(Value::as_str).unwrap_or_default();
        photos.iter().find_map(|(name, p)| {
            let src = p.get("src").and_then(Value::as_str).unwrap_or_default();
            let stem = name.rsplit_once('.').map_or(name.as_str(), |(a, _)| a);
            let result = format!("{out}/{stem}.jpg");
            (f.to_string_lossy() == src || f.to_string_lossy() == result).then(|| name.clone())
        })
    })
}

// ------------------------------------------------------------------ panel
/// Her learned looks, asked from the service once (again after it was unreachable).
fn style_picker(ctx: &egui::Context, ui: &mut egui::Ui) {
    let ask = with(|s| {
        let ask = !s.styles_asked;
        s.styles_asked = true;
        ask
    });
    if ask {
        let ctx = ctx.clone();
        std::thread::spawn(move || {
            let r = request("GET", "/api/styles", &[]);
            with(|s| match r {
                Ok(Value::Array(a)) => {
                    s.styles = a
                        .iter()
                        .filter_map(|v| Some((v.get("id")?.as_str()?.to_string(), v.get("title")?.as_str()?.to_string())))
                        .collect();
                }
                _ => s.styles_asked = false,
            });
            ctx.request_repaint();
        });
    }
    let (styles, mut cur) = with(|s| (s.styles.clone(), s.style.clone()));
    if styles.is_empty() {
        return;
    }
    let title = styles.iter().find(|(id, _)| *id == cur).map_or("Мой стиль", |(_, t)| t.as_str()).to_string();
    ui.horizontal(|ui| {
        ui.label("Стиль:");
        egui::ComboBox::from_id_salt("aistudio-style").selected_text(title).width(ui.available_width()).show_ui(ui, |ui| {
            for (id, t) in &styles {
                ui.selectable_value(&mut cur, id.clone(), t);
            }
        });
    });
    with(|s| s.style = cur);
}

/// "What did you not like, what is missing": saved on the service for the developer, nothing automatic.
fn feedback_box(app: &mut LightcraftApp, ctx: &egui::Context, ui: &mut egui::Ui, busy: bool) {
    egui::CollapsingHeader::new("💬 Замечание: что не понравилось или чего не хватает").id_salt("aistudio-feedback").show(ui, |ui| {
        let mut text = with(|s| s.feedback.clone());
        crate::text_field::TextField::multiline("field:aistudio-feedback", &mut text)
            .rows(3)
            .hint("Пишите или говорите как есть: всё сохранится, потом разберём и доделаем")
            .label("Замечание")
            .width(f32::INFINITY)
            .show(ui);
        with(|s| {
            if s.feedback != text {
                s.feedback_sent = false;
            }
            s.feedback = text;
        });
        mic_button(ctx, ui, Field::Feedback);
        ui.add_enabled_ui(!busy, |ui| {
            if crate::widgets::text_button(ui, "aistudio-feedback-send", "Отправить замечание", false).clicked() {
                if let Err(e) = app.run("aistudio.feedback", json!({})) {
                    with(|s| s.error = Some(e));
                }
            }
        });
        if with(|s| s.feedback_sent) {
            ui.label("Сохранено, спасибо!");
        }
    });
}

/// 🎤 toggle under a text field: records until pressed again, then the studio service transcribes the speech
/// (Whisper on this Mac) and the text is added to the field.
fn mic_button(ctx: &egui::Context, ui: &mut egui::Ui, field: Field) {
    let (rec, trans) = with(|s| (s.recording, s.transcribing));
    let salt = format!("aistudio-mic-{field:?}");
    if trans == Some(field) {
        ui.label("Распознаю речь…");
        return;
    }
    let label = if rec == Some(field) { "⏹ Стоп (говорите…)" } else { "🎤 Сказать голосом" };
    let other_busy = rec.is_some_and(|r| r != field) || trans.is_some();
    ui.add_enabled_ui(!other_busy, |ui| {
        if crate::widgets::text_button(ui, &salt, label, rec == Some(field)).clicked() {
            if rec == Some(field) {
                mic::stop();
            } else {
                match mic::start(ctx.clone(), field) {
                    Ok(()) => with(|s| {
                        s.recording = Some(field);
                        s.error = None;
                    }),
                    Err(e) => with(|s| s.error = Some(e)),
                }
            }
        }
    });
    if rec == Some(field) {
        ctx.request_repaint_after(Duration::from_millis(250));
    }
}

#[cfg(any(target_os = "macos", target_os = "windows"))]
mod mic {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};

    use super::{Field, field_text, request_raw, with};

    static STOP: AtomicBool = AtomicBool::new(false);

    pub(super) fn stop() {
        STOP.store(true, Ordering::SeqCst);
    }

    /// Records on its own thread (an audio stream must stay on the thread that made it) until `stop`.
    pub(super) fn start(ctx: egui::Context, field: Field) -> Result<(), String> {
        STOP.store(false, Ordering::SeqCst);
        let (tx, rx) = std::sync::mpsc::channel::<Result<(), String>>();
        std::thread::spawn(move || {
            let samples = Arc::new(Mutex::new(Vec::<f32>::new()));
            let opened = (|| -> Result<(cpal::Stream, u32, u16), String> {
                let dev = cpal::default_host().default_input_device().ok_or("Микрофон не найден")?;
                let sup = dev.default_input_config().map_err(|e| format!("Микрофон: {e}"))?;
                let (rate, ch) = (sup.sample_rate(), sup.channels());
                let cfg = sup.config();
                let err = |e| log::warn!("microphone: {e}");
                let buf = samples.clone();
                let stream = match sup.sample_format() {
                    cpal::SampleFormat::I16 => dev.build_input_stream::<i16, _, _>(
                        cfg,
                        move |d: &[i16], _: &cpal::InputCallbackInfo| {
                            if let Ok(mut b) = buf.lock() {
                                b.extend(d.iter().map(|&v| f32::from(v) / 32768.0));
                            }
                        },
                        err,
                        None,
                    ),
                    _ => dev.build_input_stream::<f32, _, _>(
                        cfg,
                        move |d: &[f32], _: &cpal::InputCallbackInfo| {
                            if let Ok(mut b) = buf.lock() {
                                b.extend_from_slice(d);
                            }
                        },
                        err,
                        None,
                    ),
                }
                .map_err(|e| format!("Нет доступа к микрофону (Системные настройки → Конфиденциальность → Микрофон): {e}"))?;
                stream.play().map_err(|e| format!("Микрофон: {e}"))?;
                Ok((stream, rate, ch))
            })();
            let (stream, rate, ch) = match opened {
                Ok(v) => {
                    let _ = tx.send(Ok(()));
                    // the speech model loads while she speaks
                    std::thread::spawn(|| request_raw("POST", "/api/transcribe/warm", "text/plain", b"", 10));
                    v
                }
                Err(e) => {
                    let _ = tx.send(Err(e));
                    return;
                }
            };
            // at most 3 minutes
            for _ in 0..(3 * 60 * 10) {
                if STOP.load(Ordering::SeqCst) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            drop(stream);
            let pcm = samples.lock().map(|b| b.clone()).unwrap_or_default();
            with(|s| {
                s.recording = None;
                s.transcribing = Some(field);
            });
            ctx.request_repaint();
            let r = request_raw("POST", "/api/transcribe", "audio/wav", &wav(&pcm, rate, ch), 300);
            with(|s| {
                s.transcribing = None;
                match r {
                    Ok(v) => {
                        let t = v.get("text").and_then(serde_json::Value::as_str).unwrap_or_default().trim().to_string();
                        if t.is_empty() {
                            s.error = Some("Не расслышал: попробуйте ещё раз, ближе к микрофону".into());
                        } else {
                            let f = field_text(s, field);
                            if !f.is_empty() && !f.ends_with(' ') {
                                f.push(' ');
                            }
                            f.push_str(&t);
                        }
                    }
                    Err(e) => s.error = Some(e),
                }
            });
            ctx.request_repaint();
        });
        rx.recv_timeout(Duration::from_secs(10)).map_err(|_| "Микрофон не ответил".to_string())?
    }

    /// 32-bit float PCM WAV.
    fn wav(pcm: &[f32], rate: u32, ch: u16) -> Vec<u8> {
        let data = (pcm.len() * 4) as u32;
        let mut o = Vec::with_capacity(44 + data as usize);
        o.extend_from_slice(b"RIFF");
        o.extend_from_slice(&(36 + data).to_le_bytes());
        o.extend_from_slice(b"WAVEfmt ");
        o.extend_from_slice(&16u32.to_le_bytes());
        o.extend_from_slice(&3u16.to_le_bytes()); // IEEE float
        o.extend_from_slice(&ch.to_le_bytes());
        o.extend_from_slice(&rate.to_le_bytes());
        o.extend_from_slice(&(rate * u32::from(ch) * 4).to_le_bytes());
        o.extend_from_slice(&(ch * 4).to_le_bytes());
        o.extend_from_slice(&32u16.to_le_bytes());
        o.extend_from_slice(b"data");
        o.extend_from_slice(&data.to_le_bytes());
        for v in pcm {
            o.extend_from_slice(&v.to_le_bytes());
        }
        o
    }
}

#[cfg(not(any(target_os = "macos", target_os = "windows")))]
mod mic {
    use super::Field;

    pub(super) fn stop() {}

    pub(super) fn start(_ctx: egui::Context, _field: Field) -> Result<(), String> {
        Err("Голосовой ввод в этой сборке не поддерживается".into())
    }
}

const STAGE: &[(&str, &str)] = &[("queued", "в очереди"), ("processing", "обрабатывается"), ("done", "готово"), ("error", "ошибка")];

pub fn show(app: &mut LightcraftApp, ui: &mut egui::Ui, active: PhotoId) {
    let t = Tokens::get(ui.ctx());
    let ctx = ui.ctx().clone();
    poll(&ctx);
    import_finished(app);
    let (busy, error, job) = with(|s| (s.busy, s.error.clone(), s.job.clone()));
    if job.as_ref().is_some_and(job_running) {
        ctx.request_repaint_after(POLL);
    }
    let dim = |s: &str| egui::RichText::new(s).color(t.text_dim);

    super::right::header(ui, "AI Студия");
    egui::Frame::NONE.inner_margin(egui::Margin::symmetric(12, 8)).show(ui, |ui| {
        ui.spacing_mut().item_spacing.y = 6.0;
        let n = app.session.selected().len();
        ui.label(dim(&format!("Выбрано фото: {n}. Напишите, что хотите получить, и нажмите «Обработать».")));
        let mut brief = with(|s| s.brief.clone());
        crate::text_field::TextField::multiline("field:aistudio-brief", &mut brief)
            .rows(4)
            .hint("Например: тёплый цвет, чистая кожа без пластика, мягкий контраст")
            .label("Пожелание")
            .width(f32::INFINITY)
            .show(ui);
        with(|s| s.brief = brief);
        mic_button(&ctx, ui, Field::Brief);
        style_picker(&ctx, ui);
        ui.add_enabled_ui(!busy && n > 0, |ui| {
            if crate::widgets::text_button(ui, "aistudio-process", &format!("Обработать ({n})"), true).clicked() {
                if let Err(e) = app.run("aistudio.process", json!({})) {
                    with(|s| s.error = Some(e));
                }
            }
        });

        if let Some(e) = &error {
            ui.label(egui::RichText::new(e).color(t.reject));
        }
        feedback_box(app, &ctx, ui, busy);
        let Some(job) = job else {
            if busy {
                ui.label(dim("Отправляю…"));
            }
            return;
        };

        crate::widgets::divider(ui);
        let photos = job.get("photos").and_then(Value::as_object).cloned().unwrap_or_default();
        let done = photos.values().filter(|p| p.get("status").and_then(Value::as_str) == Some("done")).count();
        ui.label(egui::RichText::new(format!("Готово {done} из {}", photos.len())).strong());
        if let Some(sum) = job.get("summary").and_then(Value::as_str).filter(|s| !s.is_empty()) {
            ui.label(dim(sum));
        }
        if let Some(last) = job.get("log").and_then(Value::as_array).and_then(|l| l.last()).and_then(Value::as_str) {
            ui.label(dim(last));
        }
        if crate::widgets::text_button(ui, "aistudio-open", "Открыть папку с результатами", false).clicked() {
            if let Err(e) = app.run("aistudio.openResults", json!({})) {
                with(|s| s.error = Some(e));
            }
        }

        // the active photo: its state, the assistant's replies, a comment
        crate::widgets::divider(ui);
        let Some(name) = photo_in_job(app, active) else {
            ui.label(dim("Выберите фото из этой обработки, чтобы оставить к нему комментарий."));
            return;
        };
        let p = &photos[&name];
        let st = p.get("status").and_then(Value::as_str).unwrap_or("queued");
        let st_ru = STAGE.iter().find(|(k, _)| *k == st).map_or(st, |(_, v)| v);
        let stage = p.get("stage").and_then(Value::as_str).unwrap_or_default();
        ui.label(egui::RichText::new(format!("{name}: {st_ru}")).strong());
        if st != "done" && !stage.is_empty() {
            ui.label(dim(stage));
        }
        if let Some(err) = p.get("error").and_then(Value::as_str) {
            ui.label(egui::RichText::new(err).color(t.reject));
        }
        for h in p.get("history").and_then(Value::as_array).into_iter().flatten() {
            if let Some(c) = h.get("comment").and_then(Value::as_str) {
                ui.label(format!("Вы: {c}"));
            }
            if let Some(r) = h.get("reply").and_then(Value::as_str) {
                ui.label(dim(&format!("AI: {r}")));
            }
        }
        let mut comment = with(|s| s.comment.clone());
        crate::text_field::TextField::multiline("field:aistudio-comment", &mut comment)
            .rows(3)
            .hint("Что поправить: «светлее лицо», «убери прыщик на лбу», «теплее»")
            .label("Комментарий к фото")
            .width(f32::INFINITY)
            .show(ui);
        with(|s| s.comment = comment.clone());
        mic_button(&ctx, ui, Field::Comment);
        let comment = with(|s| s.comment.clone());
        let mut all = with(|s| s.comment_all);
        ui.checkbox(&mut all, "применить ко всем фото съёмки");
        with(|s| {
            s.comment = comment;
            s.comment_all = all;
        });
        ui.add_enabled_ui(!busy && st != "processing", |ui| {
            if crate::widgets::text_button(ui, "aistudio-comment", "Исправить", true).clicked() {
                if let Err(e) = app.run("aistudio.comment", json!({})) {
                    with(|s| s.error = Some(e));
                }
            }
        });
    });
}
