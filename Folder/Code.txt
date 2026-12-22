import time
import csv
import os
import psutil
import hashlib
import multiprocessing as mp
from datetime import datetime

# ==========================================
# ตั้งค่าโหมดการทดลอง (สำหรับ Intel Core i7-13620H)
# ==========================================
# เลือกเปลี่ยนตัวแปร MODE ด้านล่างนี้เป็น:
#   "baseline"   -> ไม่ Pin คอร์ (ปล่อย Windows 11 จัดการเอง, 4 เธรด)
#   "p_1t"       -> P-core 1 เธรด [0]
#   "e_1t"       -> E-core 1 เธรด [12]
#   "p_4c"       -> P-core 4 คอร์แท้ [0, 2, 4, 6] (Fair Match เทียบกับ 4 E-core)
#   "e_4c"       -> E-core 4 คอร์แท้ [12, 13, 14, 15] (Fair Match / All E-core)
#   "p_all"      -> P-core ทั้งหมด 12 เธรด [0..11] (Stress Test ดู Thermal Throttling)

MODE = "e_4c"       # <--- เปลี่ยนชื่อโหมดตรงนี้ก่อนรันแต่ละรอบ
DURATION_SEC = 60     # <--- ระยะเวลา (วินาที) สำหรับ PoC ใช้ 60, ถ้าเก็บข้อมูลจริงใช้ 300 (5 นาที)
CONFIGS = {
    "baseline": {"cores": None, "workers": 4},
    "p_1t":     {"cores": [0], "workers": 1},
    "e_1t":     {"cores": [12], "workers": 1},
    "p_4c":     {"cores": [0, 2, 4, 6], "workers": 4},
    "e_4c":     {"cores": [12, 13, 14, 15], "workers": 4},
    "p_all":    {"cores": list(range(0, 12)), "workers": 12},
}

def worker_task(worker_id, core_to_pin, duration, counter, stop_event):
    """โปรเซสลูกสำหรับสร้างภาระงาน CPU 100% บนคอร์ที่กำหนด"""
    if core_to_pin is not None:
        try:
            p = psutil.Process(os.getpid())
            p.cpu_affinity([core_to_pin])
        except Exception as e:
            print(f"[WARN] Worker {worker_id} pin core {core_to_pin} failed: {e}")

    data = f"dvfs_project_worker_{worker_id}".encode()
    local_iters = 0
    end_time = time.time() + duration

    while time.time() < end_time and not stop_event.is_set():
        # Workload: SHA-256 Hashing ต่อเนื่อง
        for _ in range(500):
            data = hashlib.sha256(data).digest()
        local_iters += 500

        # อัปเดตยอดรวมให้โปรเซสแม่เป็นระยะ (ลด overhead ของ Lock)
        if local_iters >= 10000:
            with counter.get_lock():
                counter.value += local_iters
            local_iters = 0

    # เก็บตกยอดที่เหลือ
    if local_iters > 0:
        with counter.get_lock():
            counter.value += local_iters

def main():
    cfg = CONFIGS[MODE]
    cores = cfg["cores"]
    num_workers = cfg["workers"]
    output_csv = f"result_{MODE}_{DURATION_SEC}s.csv"

    print("=" * 60)
    print(f"MODE       : {MODE}")
    print(f"PIN CORES  : {cores if cores else 'Auto (OS Scheduler)'}")
    print(f"WORKERS    : {num_workers} processes")
    print(f"DURATION   : {DURATION_SEC} seconds")
    print(f"OUTPUT CSV : {output_csv}")
    print("=" * 60)

    counter = mp.Value('Q', 0)  # ตัวนับ Throughput รวมแบบ Thread-safe
    stop_event = mp.Event()
    processes = []

    start_time = time.time()
    for i in range(num_workers):
        target_core = cores[i] if cores is not None else None
        p = mp.Process(target=worker_task, args=(i, target_core, DURATION_SEC, counter, stop_event))
        p.start()
        processes.append(p)

    # เก็บ Log ทุกๆ 1 วินาที
    last_total = 0
    next_log = start_time + 1.0

    with open(output_csv, mode="w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["timestamp", "elapsed_sec", "throughput_iter_per_sec", "avg_cpu_freq_mhz", "total_cpu_percent"])

        try:
            while time.time() - start_time < DURATION_SEC:
                time.sleep(0.1)
                now = time.time()
                if now >= next_log:
                    elapsed = round(now - start_time, 1)
                    with counter.get_lock():
                        current_total = counter.value
                    throughput = current_total - last_total
                    last_total = current_total

                    freq = psutil.cpu_freq()
                    freq_mhz = round(freq.current, 1) if freq else 0
                    cpu_pct = psutil.cpu_percent(interval=None)

                    writer.writerow([
                        datetime.now().strftime("%H:%M:%S"),
                        elapsed,
                        throughput,
                        freq_mhz,
                        cpu_pct
                    ])
                    print(f"[{elapsed:5.1f}s] Throughput: {throughput:>10,} iter/s | Freq: {freq_mhz:>6.1f} MHz | Total CPU: {cpu_pct:>5.1f}%")
                    next_log += 1.0
        except KeyboardInterrupt:
            print("\n[INFO] Interrupted by user. Stopping workers...")
            stop_event.set()

    for p in processes:
        p.join()

    print(f"[DONE] Saved log to {output_csv}")

if __name__ == "__main__":
    mp.freeze_support()  # จำเป็นสำหรับ Windows multiprocessing
    main()