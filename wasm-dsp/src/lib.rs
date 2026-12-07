const SAMPLE_COUNT: usize = 1024;
const HALF_SAMPLE_COUNT: usize = SAMPLE_COUNT / 2;

#[repr(align(16))]
struct Buffers {
    input: [f32; SAMPLE_COUNT],
    output: [f32; SAMPLE_COUNT],
}

static mut BUFFERS: Buffers = Buffers {
    input: [0.0; SAMPLE_COUNT],
    output: [0.0; SAMPLE_COUNT],
};

#[no_mangle]
pub extern "C" fn get_input_ptr() -> *mut f32 {
    // Raw pointers keep the exported memory usable without creating references to mutable statics.
    unsafe { core::ptr::addr_of_mut!(BUFFERS.input).cast::<f32>() }
}

#[no_mangle]
pub extern "C" fn get_output_ptr() -> *const f32 {
    unsafe { core::ptr::addr_of!(BUFFERS.output).cast::<f32>() }
}

#[no_mangle]
pub extern "C" fn compute_fft_thd() -> f32 {
    let input = get_input_ptr();
    let output = get_output_ptr().cast_mut();

    unsafe {
        let mut real = [0.0_f32; SAMPLE_COUNT];
        let mut imaginary = [0.0_f32; SAMPLE_COUNT];
        for (index, sample) in real.iter_mut().enumerate() {
            *sample = input.add(index).read();
        }

        let mut reversed = 0;
        for index in 1..SAMPLE_COUNT {
            let mut bit = SAMPLE_COUNT >> 1;
            while reversed & bit != 0 {
                reversed ^= bit;
                bit >>= 1;
            }
            reversed ^= bit;
            if index < reversed {
                real.swap(index, reversed);
                imaginary.swap(index, reversed);
            }
        }

        let mut width = 2;
        while width <= SAMPLE_COUNT {
            let half_width = width / 2;
            for offset in 0..half_width {
                let angle = -core::f32::consts::TAU * offset as f32 / width as f32;
                let twiddle_real = angle.cos();
                let twiddle_imaginary = angle.sin();
                let mut index = offset;
                while index < SAMPLE_COUNT {
                    let even_real = real[index];
                    let even_imaginary = imaginary[index];
                    let odd_index = index + half_width;
                    let odd_real = real[odd_index];
                    let odd_imaginary = imaginary[odd_index];
                    let transformed_real =
                        twiddle_real * odd_real - twiddle_imaginary * odd_imaginary;
                    let transformed_imaginary =
                        twiddle_real * odd_imaginary + twiddle_imaginary * odd_real;

                    real[index] = even_real + transformed_real;
                    imaginary[index] = even_imaginary + transformed_imaginary;
                    real[odd_index] = even_real - transformed_real;
                    imaginary[odd_index] = even_imaginary - transformed_imaginary;
                    index += width;
                }
            }
            width *= 2;
        }

        let mut fundamental_bin = 1;
        let mut fundamental_magnitude = 0.0_f32;
        for bin in 1..=HALF_SAMPLE_COUNT {
            let scale = if bin == HALF_SAMPLE_COUNT {
                1.0 / SAMPLE_COUNT as f32
            } else {
                2.0 / SAMPLE_COUNT as f32
            };
            let magnitude = real[bin].hypot(imaginary[bin]) * scale;
            *output.add(bin) = magnitude;
            if magnitude > fundamental_magnitude {
                fundamental_bin = bin;
                fundamental_magnitude = magnitude;
            }
        }

        *output = real[0] / SAMPLE_COUNT as f32;
        let mut harmonic_power = 0.0_f32;
        let mut harmonic_bin = fundamental_bin.saturating_mul(2);
        while harmonic_bin <= HALF_SAMPLE_COUNT {
            let magnitude = *output.add(harmonic_bin);
            harmonic_power += magnitude * magnitude;
            harmonic_bin += fundamental_bin;
        }

        if fundamental_magnitude <= f32::EPSILON {
            0.0
        } else {
            harmonic_power.sqrt() / fundamental_magnitude * 100.0
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{compute_fft_thd, get_input_ptr, get_output_ptr};
    use std::sync::Mutex;

    const SAMPLE_COUNT: usize = 1024;
    const FUNDAMENTAL_BIN: usize = 50;
    static TEST_LOCK: Mutex<()> = Mutex::new(());

    fn fill_signal(third_harmonic: f32, fifth_harmonic: f32) {
        let input = get_input_ptr();
        unsafe {
            for index in 0..SAMPLE_COUNT {
                let phase = core::f32::consts::TAU * FUNDAMENTAL_BIN as f32 * index as f32
                    / SAMPLE_COUNT as f32;
                *input.add(index) = phase.sin()
                    + third_harmonic * (3.0 * phase).sin()
                    + fifth_harmonic * (5.0 * phase).sin();
            }
        }
    }

    #[test]
    fn fft_finds_the_50_hz_peak_bin() {
        let _guard = TEST_LOCK.lock().unwrap();
        fill_signal(0.0, 0.0);
        let distortion = compute_fft_thd();
        let output = get_output_ptr();
        let peak_bin = unsafe {
            (1..=SAMPLE_COUNT / 2)
                .max_by(|left, right| (*output.add(*left)).total_cmp(&*output.add(*right)))
                .unwrap()
        };
        assert_eq!(peak_bin, FUNDAMENTAL_BIN);
        assert!(distortion < 0.01, "unexpected THD: {distortion}%");
    }

    #[test]
    fn thd_reports_the_third_and_fifth_harmonics() {
        let _guard = TEST_LOCK.lock().unwrap();
        fill_signal(0.1, 0.05);
        let distortion = compute_fft_thd();
        let repeated_distortion = compute_fft_thd();
        let expected = (0.1_f32.powi(2) + 0.05_f32.powi(2)).sqrt() * 100.0;
        assert!(
            (distortion - expected).abs() < 0.01,
            "expected {expected}% THD, got {distortion}%"
        );
        assert!(
            (repeated_distortion - distortion).abs() < 0.01,
            "repeated FFT changed THD from {distortion}% to {repeated_distortion}%"
        );
    }
}
