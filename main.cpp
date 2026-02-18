#include <bits/stdc++.h>
#include "ring_buffer.h"

using namespace std;

const int SAMPLE_COUNT = 1000;
const int BUFFER_SIZE = 200;
const int PRODUCER_SLEEP_MS = 1;
const int CONSUMER_SLEEP_MS = 4;  // Strong overload for clear novelty

const int MAX_WAIT_BOUND_MS = 20;  // Formal hard bound for producer latency (t_max = 20 ms)

double generateSignal(int index) {
    static vector<double> ecg_data;
    static bool loaded = false;

    if (!loaded) {
        ifstream file("ecg_signal.txt");
        if (file.is_open()) {
            double val;
            while (file >> val) {
                ecg_data.push_back(val);
            }
            file.close();
            loaded = true;
            cout << "Loaded " << ecg_data.size() << " real ECG samples from ecg_signal.txt\n";
        } else {
            cout << "ecg_signal.txt not found — falling back to sine wave\n";
            loaded = true;
        }
    }

    if (!ecg_data.empty() && index < ecg_data.size()) {
        return ecg_data[index];  // Use real ECG value
    }

    // Fallback to noisy sine if ECG not available
    static default_random_engine gen;
    static normal_distribution<double> dist(0.0, 0.05);
    double x = 2 * M_PI * index / 100.0;
    return sin(x) + dist(gen);
}

double computeMSE(const vector<double>& captured, int trigger_idx) {
    if (captured.empty() || trigger_idx < 0) return 0.0;
    double mse = 0.0;
    for (size_t i = 0; i < captured.size(); ++i) {
        int idx = trigger_idx + static_cast<int>(i);
        double ideal = 0.0;  // For real ECG, ideal = 0 (focus on noise/distortion)
        double err = captured[i] - ideal;
        mse += err * err;
    }
    return mse / captured.size();
}

double computeAvgDerivative(const vector<double>& data) {
    if (data.size() < 2) return 0.0;
    double sum = 0.0;
    for (size_t i = 1; i < data.size(); ++i) {
        sum += std::abs(data[i] - data[i - 1]);
    }
    return sum / (data.size() - 1);
}

void producer(RingBuffer<double>& buffer) {
    for (int i = 0; i < SAMPLE_COUNT; ++i) {
        buffer.push(generateSignal(i));
        this_thread::sleep_for(chrono::milliseconds(PRODUCER_SLEEP_MS));
    }
    cout << "Producer finished pushing\n";
}

void consumer(RingBuffer<double>& buffer, const string& full_csv,
              const string& cap_csv, const string& metrics_txt) {
    vector<double> full_signal;
    vector<double> captured_signal;
    auto start = chrono::high_resolution_clock::now();

    double prev = 0.0;
    bool triggered = false;
    int capture_count = 0;
    int trigger_index = -1;
    size_t pre_trigger = 0;

    try {
        for (int i = 0; i < SAMPLE_COUNT; ++i) {
            double value = buffer.pop();
            full_signal.push_back(value);

            if (!triggered) {
                // Trigger on rising edge (R-peak detection for ECG)
                if (prev < 0.5 && value >= 0.5) {
                    triggered = true;
                    trigger_index = static_cast<int>(full_signal.size() - 1);
                    pre_trigger = full_signal.size();
                }
            } else if (capture_count < 150) {
                captured_signal.push_back(value);
                ++capture_count;
            }

            prev = value;
            this_thread::sleep_for(chrono::milliseconds(CONSUMER_SLEEP_MS));
        }
    } catch (const std::runtime_error&) {
        cout << "Consumer stopped early: processed " << full_signal.size() << " samples\n";
    }

    auto end = chrono::high_resolution_clock::now();
    double latency_ms = chrono::duration<double, milli>(end - start).count();

    // SNR calculation (higher = better signal quality)
    double signal_power = 0.0, error_power = 0.0;
    for (size_t i = 0; i < captured_signal.size(); ++i) {
        int idx = trigger_index + static_cast<int>(i);
        double ideal = 0.0;  // For real ECG, ideal = 0 (focus on noise/distortion)
        double err = captured_signal[i] - ideal;
        signal_power += ideal * ideal;
        error_power += err * err;
    }
    double snr = (error_power > 0) ? 10 * log10(signal_power / error_power) : 0.0;

    // Save full signal CSV
    ofstream f(full_csv);
    f << "index,value\n";
    for (size_t i = 0; i < full_signal.size(); ++i) f << i << "," << full_signal[i] << "\n";
    f.close();

    // Save captured post-trigger CSV
    ofstream c(cap_csv);
    c << "index,value\n";
    for (size_t i = 0; i < captured_signal.size(); ++i) c << i << "," << captured_signal[i] << "\n";
    c.close();

    double mse = computeMSE(captured_signal, trigger_index);
    double deriv_full = computeAvgDerivative(full_signal);
    double deriv_cap = computeAvgDerivative(captured_signal);
    double deriv_ratio = (deriv_full > 0.0) ? deriv_cap / deriv_full : 0.0;

    ofstream l(metrics_txt);
    l << "Latency (ms): " << latency_ms << "\n";
    l << "Drops: " << buffer.getDropCount() << "\n";
    l << "Max Producer Wait (ms): " << buffer.getMaxProducerWaitMs() << "\n";
    l << "Pre-trigger samples: " << pre_trigger << "\n";
    l << "Captured samples: " << captured_signal.size() << "\n";
    l << "MSE: " << mse << "\n";
    l << "Deriv ratio: " << deriv_ratio << "\n";
    l << "SNR (dB): " << snr << "\n";
    l.close();

    cout << "Consumer finished → " << metrics_txt 
         << " [Drops: " << buffer.getDropCount() 
         << " | MSE: " << mse 
         << " | Deriv: " << deriv_ratio 
         << " | SNR: " << snr << " dB]\n";
}

int main() {
    cout << "Running experiments (producer " << PRODUCER_SLEEP_MS 
         << " ms, consumer " << CONSUMER_SLEEP_MS << " ms)...\n\n";

    auto run_mode = [&](const string& name, BufferMode mode, std::chrono::milliseconds timeout = std::chrono::milliseconds(MAX_WAIT_BOUND_MS)) {
        cout << "=== " << name << " ===\n";
        RingBuffer<double> buffer(BUFFER_SIZE, mode, timeout);
        thread prod(producer, ref(buffer));
        thread cons(consumer, ref(buffer), "full_" + name + ".csv", "cap_" + name + ".csv", "metrics_" + name + ".txt");
        prod.join();
        buffer.finish();  // Signal end of production
        cons.join();
    };

    run_mode("DROP", BufferMode::DROP);
    run_mode("WAIT", BufferMode::WAIT);
    run_mode("TIMED", BufferMode::TIMED_WAIT);
    run_mode("ADAPTIVE", BufferMode::ADAPTIVE_TIMED_WAIT);
    run_mode("ADAPTIVE_IMPORTANCE", BufferMode::ADAPTIVE_IMPORTANCE);

    // NEW BASELINES
    run_mode("RANDOM_DROP", BufferMode::RANDOM_DROP);
    run_mode("DROP_MIDDLE", BufferMode::DROP_MIDDLE);
    run_mode("DROP_LOW_VARIANCE", BufferMode::DROP_LOW_VARIANCE);

    cout << "\nAll experiments completed.\n";
    cout << "Check metrics_*.txt files for Drops, Max Wait, MSE, Deriv ratio, SNR.\n";
    return 0;
}
