use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};

use image::codecs::jpeg::JpegEncoder;
use image::codecs::png::PngEncoder;
use image::imageops::FilterType;
use image::{ColorType, ImageEncoder, Rgba, RgbaImage};
use thiserror::Error;

static MOCK_FRAME_SEQ: AtomicU64 = AtomicU64::new(0);

/// Captured screen image ready to be sent as binary payload to the server.
#[derive(Debug, Clone)]
pub struct CapturedImage {
    pub width: u32,
    pub height: u32,
    pub format: String,
    pub backend: String,
    pub png_bytes: Vec<u8>,
}

/// Errors produced while capturing a screenshot.
#[derive(Debug, Error)]
pub enum CaptureError {
    #[error("screenshot capture failed: {0}")]
    Failed(String),

    #[error("PNG encoding/decoding error: {0}")]
    Image(#[from] image::ImageError),

    #[error("I/O error during screenshot capture: {0}")]
    Io(#[from] std::io::Error),
}

/// Abstraction over screen capture backends, allowing both real OS capture and headless testing.
pub trait ScreenCapturer: Send + Sync {
    fn capture(
        &self,
        display: Option<usize>,
    ) -> Pin<Box<dyn Future<Output = Result<CapturedImage, CaptureError>> + Send + '_>>;
}

/// Real operating-system screen capturer.
///
/// Supported backends:
/// - **Linux (X11)**: Pure-Rust X11 root-window capture (`x11rb`).
/// - **Windows**: Win32 GDI (`BitBlt` / `GetDIBits`).
#[derive(Debug, Default)]
pub struct SystemCapturer;

impl ScreenCapturer for SystemCapturer {
    fn capture(
        &self,
        display: Option<usize>,
    ) -> Pin<Box<dyn Future<Output = Result<CapturedImage, CaptureError>> + Send + '_>> {
        Box::pin(async move { capture_platform(display).await })
    }
}

/// Synthetic PNG capturer for headless environments and automated integration tests.
#[derive(Debug, Clone)]
pub struct MockCapturer {
    pub width: u32,
    pub height: u32,
}

impl Default for MockCapturer {
    fn default() -> Self {
        Self {
            width: 640,
            height: 360,
        }
    }
}

impl ScreenCapturer for MockCapturer {
    fn capture(
        &self,
        display: Option<usize>,
    ) -> Pin<Box<dyn Future<Output = Result<CapturedImage, CaptureError>> + Send + '_>> {
        let width = self.width;
        let height = self.height;
        let seq = MOCK_FRAME_SEQ.fetch_add(1, Ordering::Relaxed) as u32;
        let offset = (display.unwrap_or(0) as u32)
            .wrapping_mul(37)
            .wrapping_add(seq.wrapping_mul(19));
        let bar_x = (seq.wrapping_mul(24)) % width.max(1);
        Box::pin(async move {
            let mut img = RgbaImage::new(width, height);
            for (x, y, pixel) in img.enumerate_pixels_mut() {
                let border = x < 4 || y < 4 || x >= width - 4 || y >= height - 4;
                if border {
                    *pixel = Rgba([230, 80, 50, 255]);
                } else if x >= bar_x && x < bar_x.saturating_add(18) {
                    *pixel = Rgba([250, 245, 220, 255]);
                } else {
                    let r = (((x + offset) * 255) / width.max(1)) as u8;
                    let g = ((y * 255) / height.max(1)) as u8;
                    let stripe = if (x + y + seq * 6) % 40 < 4 { 220 } else { 90 };
                    *pixel = Rgba([r, g, stripe, 255]);
                }
            }
            let png_bytes = encode_rgba_png(&img)?;
            Ok(CapturedImage {
                width,
                height,
                format: "png".to_string(),
                backend: "mock".to_string(),
                png_bytes,
            })
        })
    }
}

/// Downscale (if wider than `max_width`) and JPEG-encode a captured image.
pub fn encode_stream_jpeg(
    image_bytes: &[u8],
    max_width: Option<u32>,
    quality: u8,
) -> Result<(u32, u32, Vec<u8>), CaptureError> {
    let mut dyn_img = image::load_from_memory(image_bytes)?;
    if let Some(target_w) = max_width.filter(|&w| w >= 64) {
        if dyn_img.width() > target_w {
            let target_h = ((u64::from(dyn_img.height()) * u64::from(target_w))
                / u64::from(dyn_img.width().max(1)))
            .max(1) as u32;
            dyn_img = dyn_img.resize_exact(target_w, target_h, FilterType::Triangle);
        }
    }

    let rgb = dyn_img.to_rgb8();
    let width = rgb.width();
    let height = rgb.height();

    let mut out = Vec::new();
    let mut encoder = JpegEncoder::new_with_quality(&mut out, quality.clamp(10, 95));
    encoder.encode(rgb.as_raw(), width, height, ColorType::Rgb8.into())?;

    Ok((width, height, out))
}

pub(crate) fn encode_rgba_png(img: &RgbaImage) -> Result<Vec<u8>, CaptureError> {
    let mut out = Vec::new();
    let encoder = PngEncoder::new(&mut out);
    encoder.write_image(
        img.as_raw(),
        img.width(),
        img.height(),
        ColorType::Rgba8.into(),
    )?;
    Ok(out)
}

// ============================================================================
// Linux X11 backend (pure-Rust x11rb)
// ============================================================================
#[cfg(target_os = "linux")]
async fn capture_platform(display: Option<usize>) -> Result<CapturedImage, CaptureError> {
    if std::env::var_os("DISPLAY").is_none() {
        return Err(CaptureError::Failed(
            "X11 DISPLAY is not set (only Linux X11 and Windows are supported; pass --mock-screen for headless testing)"
                .to_string(),
        ));
    }

    tokio::task::spawn_blocking(move || capture_linux_x11_sync(display))
        .await
        .map_err(|e| CaptureError::Failed(format!("x11 capture task panicked: {e}")))?
}

#[cfg(target_os = "linux")]
fn capture_linux_x11_sync(display: Option<usize>) -> Result<CapturedImage, CaptureError> {
    use x11rb::connection::Connection;
    use x11rb::image::{Image as X11Image, PixelLayout};

    let (conn, default_screen) = x11rb::connect(None)
        .map_err(|e| CaptureError::Failed(format!("X11 connection failed: {e}")))?;
    let roots = &conn.setup().roots;
    let screen_idx = display.unwrap_or(default_screen);
    let screen = roots.get(screen_idx).ok_or_else(|| {
        CaptureError::Failed(format!(
            "X11 screen index {screen_idx} out of range (available: {})",
            roots.len()
        ))
    })?;

    let width = screen.width_in_pixels;
    let height = screen.height_in_pixels;

    let (raw_img, visual_id) = X11Image::get(&conn, screen.root, 0, 0, width, height)
        .map_err(|e| CaptureError::Failed(format!("X11 GetImage failed: {e}")))?;

    let visual = screen
        .allowed_depths
        .iter()
        .flat_map(|depth| depth.visuals.iter())
        .find(|v| v.visual_id == visual_id)
        .ok_or_else(|| {
            CaptureError::Failed(format!("could not find X11 visual 0x{visual_id:x}"))
        })?;

    let layout = PixelLayout::from_visual_type(*visual)
        .map_err(|e| CaptureError::Failed(format!("unsupported X11 visual layout: {e}")))?;

    let mut rgba = RgbaImage::new(u32::from(width), u32::from(height));
    for y in 0..height {
        for x in 0..width {
            let pixel = raw_img.get_pixel(x, y);
            let (r, g, b) = layout.decode(pixel);
            rgba.put_pixel(
                u32::from(x),
                u32::from(y),
                Rgba([(r >> 8) as u8, (g >> 8) as u8, (b >> 8) as u8, 255]),
            );
        }
    }

    let png_bytes = encode_rgba_png(&rgba)?;
    Ok(CapturedImage {
        width: u32::from(width),
        height: u32::from(height),
        format: "png".to_string(),
        backend: "x11rb".to_string(),
        png_bytes,
    })
}

// ============================================================================
// Windows backend: Win32 GDI BitBlt + GetDIBits
// ============================================================================
#[cfg(target_os = "windows")]
async fn capture_platform(_display: Option<usize>) -> Result<CapturedImage, CaptureError> {
    tokio::task::spawn_blocking(capture_windows_gdi)
        .await
        .map_err(|e| CaptureError::Failed(format!("Windows GDI capture task panicked: {e}")))?
}

#[cfg(target_os = "windows")]
fn capture_windows_gdi() -> Result<CapturedImage, CaptureError> {
    use std::ffi::c_void;
    use std::ptr;

    const SM_CXSCREEN: i32 = 0;
    const SM_CYSCREEN: i32 = 1;
    const SRCCOPY: u32 = 0x00CC_0020;
    const BI_RGB: u32 = 0;
    const DIB_RGB_COLORS: u32 = 0;

    #[repr(C)]
    struct BitmapInfoHeader {
        bi_size: u32,
        bi_width: i32,
        bi_height: i32,
        bi_planes: u16,
        bi_bit_count: u16,
        bi_compression: u32,
        bi_size_image: u32,
        bi_x_pels_per_meter: i32,
        bi_y_pels_per_meter: i32,
        bi_clr_used: u32,
        bi_clr_important: u32,
    }

    #[link(name = "user32")]
    extern "system" {
        fn GetSystemMetrics(index: i32) -> i32;
        fn GetDC(hwnd: *mut c_void) -> *mut c_void;
        fn ReleaseDC(hwnd: *mut c_void, hdc: *mut c_void) -> i32;
    }

    #[link(name = "gdi32")]
    extern "system" {
        fn CreateCompatibleDC(hdc: *mut c_void) -> *mut c_void;
        fn CreateCompatibleBitmap(hdc: *mut c_void, cx: i32, cy: i32) -> *mut c_void;
        fn SelectObject(hdc: *mut c_void, h: *mut c_void) -> *mut c_void;
        fn BitBlt(
            hdc: *mut c_void,
            x: i32,
            y: i32,
            cx: i32,
            cy: i32,
            hdc_src: *mut c_void,
            x1: i32,
            y1: i32,
            rop: u32,
        ) -> i32;
        fn GetDIBits(
            hdc: *mut c_void,
            hbm: *mut c_void,
            start: u32,
            c_lines: u32,
            lpv_bits: *mut c_void,
            lpbmi: *mut BitmapInfoHeader,
            usage: u32,
        ) -> i32;
        fn DeleteObject(ho: *mut c_void) -> i32;
        fn DeleteDC(hdc: *mut c_void) -> i32;
    }

    unsafe {
        let width = GetSystemMetrics(SM_CXSCREEN);
        let height = GetSystemMetrics(SM_CYSCREEN);
        if width <= 0 || height <= 0 {
            return Err(CaptureError::Failed(
                "GetSystemMetrics returned invalid screen dimensions".to_string(),
            ));
        }

        let hdc_screen = GetDC(ptr::null_mut());
        if hdc_screen.is_null() {
            return Err(CaptureError::Failed("GetDC failed".to_string()));
        }

        let hdc_mem = CreateCompatibleDC(hdc_screen);
        let hbm = CreateCompatibleBitmap(hdc_screen, width, height);
        if hdc_mem.is_null() || hbm.is_null() {
            if !hbm.is_null() {
                DeleteObject(hbm);
            }
            if !hdc_mem.is_null() {
                DeleteDC(hdc_mem);
            }
            ReleaseDC(ptr::null_mut(), hdc_screen);
            return Err(CaptureError::Failed(
                "CreateCompatibleDC/Bitmap failed".to_string(),
            ));
        }

        let old = SelectObject(hdc_mem, hbm);
        let ok = BitBlt(hdc_mem, 0, 0, width, height, hdc_screen, 0, 0, SRCCOPY);

        let mut bmi = BitmapInfoHeader {
            bi_size: std::mem::size_of::<BitmapInfoHeader>() as u32,
            bi_width: width,
            bi_height: -height, // top-down DIB
            bi_planes: 1,
            bi_bit_count: 32,
            bi_compression: BI_RGB,
            bi_size_image: 0,
            bi_x_pels_per_meter: 0,
            bi_y_pels_per_meter: 0,
            bi_clr_used: 0,
            bi_clr_important: 0,
        };

        let mut buf = vec![0u8; (width as usize) * (height as usize) * 4];
        let lines = if ok != 0 {
            GetDIBits(
                hdc_mem,
                hbm,
                0,
                height as u32,
                buf.as_mut_ptr().cast::<c_void>(),
                &mut bmi,
                DIB_RGB_COLORS,
            )
        } else {
            0
        };

        SelectObject(hdc_mem, old);
        DeleteObject(hbm);
        DeleteDC(hdc_mem);
        ReleaseDC(ptr::null_mut(), hdc_screen);

        if ok == 0 || lines == 0 {
            return Err(CaptureError::Failed(
                "Win32 BitBlt/GetDIBits failed".to_string(),
            ));
        }

        for chunk in buf.chunks_exact_mut(4) {
            chunk.swap(0, 2);
            chunk[3] = 255;
        }

        let rgba = RgbaImage::from_raw(width as u32, height as u32, buf)
            .ok_or_else(|| CaptureError::Failed("failed to construct RGBA buffer".to_string()))?;
        let png_bytes = encode_rgba_png(&rgba)?;

        Ok(CapturedImage {
            width: width as u32,
            height: height as u32,
            format: "png".to_string(),
            backend: "win32-gdi".to_string(),
            png_bytes,
        })
    }
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
async fn capture_platform(_display: Option<usize>) -> Result<CapturedImage, CaptureError> {
    Err(CaptureError::Failed(
        "screen capture is only supported on Linux X11 and Windows".to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mock_capturer_produces_decodable_png() {
        let cap = MockCapturer {
            width: 320,
            height: 180,
        };
        let shot = cap.capture(None).await.unwrap();
        assert_eq!(shot.width, 320);
        assert_eq!(shot.height, 180);
        assert_eq!(shot.format, "png");
        assert_eq!(shot.backend, "mock");

        let decoded = image::load_from_memory(&shot.png_bytes).unwrap();
        assert_eq!(decoded.width(), 320);
        assert_eq!(decoded.height(), 180);

        let (w, h, jpeg) = encode_stream_jpeg(&shot.png_bytes, Some(160), 75).unwrap();
        assert_eq!(w, 160);
        assert_eq!(h, 90);
        assert!(jpeg.starts_with(&[0xFF, 0xD8, 0xFF]));
        let decoded_jpeg = image::load_from_memory(&jpeg).unwrap();
        assert_eq!(decoded_jpeg.width(), 160);
        assert_eq!(decoded_jpeg.height(), 90);
    }
}
