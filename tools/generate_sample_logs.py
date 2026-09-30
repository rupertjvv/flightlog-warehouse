"""
generate_sample_logs.py - Writes synthetic FPV blackbox logs for testing the pipeline.

The hard part of a data project is usually getting the data. This writes
decoded blackbox logs that look realistic, so the pipeline can be built, tested
and demonstrated without a drone or a flight controller.

The signals are synthetic and deliberately so: motor noise sits at a known
frequency, the craft trails a smooth setpoint with a little lag, and the motors
occasionally saturate. That gives the pipeline something real to measure
(noise, tracking error, saturation) while staying fully reproducible from a
seed. The columns are a simplified set of what `blackbox_decode` writes, with
the axes named rather than numbered.

It has four parts:
 - generate_flight() builds the rows for one flight
 - write_flight() saves a flight as a CSV
 - generate() writes a batch of flights, one seed each
 - main() is the command line wrapper the Makefile calls

Author: Rupert
"""

import argparse
import csv
import math
import os
import random

AXES = ("roll", "pitch", "yaw")
MOTORS = 4
DSHOT_MAX = 2047.0   # top of the DShot motor range

FIELDNAMES = (
    ["time_us"]
    + ["gyro_%s" % axis for axis in AXES]
    + ["setpoint_%s" % axis for axis in AXES]
    + ["motor_%d" % index for index in range(MOTORS)]
)


# Rupert - Created function, a smooth bounded stick input in deg/s
def _manoeuvre(t, phase):
    # two sine waves at unrelated frequencies, so the path does not repeat in a flight
    return (180.0 * math.sin(2 * math.pi * 0.3 * t + phase)
            + 90.0 * math.sin(2 * math.pi * 0.11 * t + 1.7 * phase))


# Rupert - Created function, yields one row per logged loop iteration for one flight
def generate_flight(rng, duration_s=20.0, sample_rate_hz=2000.0):
    # each flight gets its own character, drawn within believable ranges
    motor_hz = rng.uniform(200.0, 550.0)       # fundamental motor noise frequency
    noise_amp = rng.uniform(3.0, 14.0)         # gyro noise amplitude, deg/s
    tracking_lag_s = rng.uniform(0.01, 0.05)   # how far the gyro trails the setpoint
    saturation = rng.uniform(0.0, 0.25)        # fraction of motor samples pinned high
    phases = [rng.uniform(0, 2 * math.pi) for _ in AXES]

    samples = int(duration_s * sample_rate_hz)
    dt = 1.0 / sample_rate_hz
    for i in range(samples):
        t = i * dt
        row = {"time_us": int(round(t * 1e6))}

        throttle = 0.0
        for axis, phase in zip(AXES, phases):
            setpoint = _manoeuvre(t, phase)
            trailed = _manoeuvre(t - tracking_lag_s, phase)   # gyro lags the command
            tone = noise_amp * math.sin(2 * math.pi * motor_hz * t + phase)
            hiss = rng.gauss(0.0, noise_amp * 0.2)
            row["setpoint_%s" % axis] = round(setpoint, 3)
            row["gyro_%s" % axis] = round(trailed + tone + hiss, 3)
            throttle += abs(setpoint)

        # motors ride a common throttle with some spread between them, and the odd
        # sample pinned high so saturation can be measured later
        base = 1000.0 + (throttle / len(AXES)) * 2.0
        for index in range(MOTORS):
            value = base + rng.uniform(-80.0, 80.0)
            if rng.random() < saturation:
                value = DSHOT_MAX
            row["motor_%d" % index] = int(min(DSHOT_MAX, max(0.0, value)))

        yield row


# Rupert - Created function, writes one flight's rows to a CSV with a header
def write_flight(path, rows):
    with open(path, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDNAMES)
        writer.writeheader()
        writer.writerows(rows)


# Rupert - Created function, writes a batch of flights into out_dir and returns their paths
def generate(out_dir, flights=8, seed=244, duration_s=20.0, sample_rate_hz=2000.0):
    os.makedirs(out_dir, exist_ok=True)
    paths = []
    for index in range(flights):
        # a seed per flight keeps every file reproducible on its own
        rng = random.Random("%d-%d" % (seed, index))
        rows = generate_flight(rng, duration_s, sample_rate_hz)
        path = os.path.join(out_dir, "flight_%03d.csv" % index)
        write_flight(path, rows)
        paths.append(path)
    return paths


# Rupert - Created function, command line options for the generator
def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Generate synthetic FPV blackbox logs for the pipeline.")
    parser.add_argument("--out", default="data/raw", help="output directory")
    parser.add_argument("--flights", type=int, default=8, help="number of logs")
    parser.add_argument("--seed", type=int, default=244, help="base random seed")
    parser.add_argument("--duration", type=float, default=20.0,
                        help="seconds per flight")
    parser.add_argument("--rate", type=float, default=2000.0,
                        help="sample rate in Hz")
    args = parser.parse_args(argv)

    paths = generate(args.out, args.flights, args.seed, args.duration, args.rate)
    print("Wrote %d logs to %s" % (len(paths), args.out))


if __name__ == "__main__":
    main()
