import pandas as pd
import numpy as np

# параметры
N = 1000000
np.random.seed(42)

# временная шкала (по секундам — реалистичнее для сенсора)
timestamps = pd.date_range(
    start="2023-01-01",
    periods=N,
    freq="s"
)

time_index = np.arange(N)

# суточная сезонность (86400 секунд)
daily_cycle = 10 * np.sin(2 * np.pi * time_index / 86400)

# недельная сезонность
weekly_cycle = 5 * np.sin(2 * np.pi * time_index / (86400 * 7))

# эмуляция старения оборудования
drift = np.zeros(N)
drift[int(N*0.5):] = np.linspace(0, 5, N - int(N*0.5))

# температура
temperature = (
    20
    + 5 * np.sin(2 * np.pi * time_index / 86400)
    + weekly_cycle
    + drift
    + np.random.normal(0, 1.5, N)
)

# напряжение
voltage = 220 + drift + np.random.normal(0, 3, N)

# ток (зависит от температуры)
current = (
    5
    + daily_cycle / 10
    + 0.02 * temperature
    + np.random.normal(0, 0.5, N)
)

# мощность
power = voltage * current / 100

# создаём аномалии
is_anomaly = np.zeros(N)
anomaly_indices = np.random.choice(N, size=int(N * 0.05), replace=False)

for idx in anomaly_indices:
    anomaly_type = np.random.choice(["overheat", "voltage_drop", "spike"])

    if anomaly_type == "overheat":
        temperature[idx] += np.random.uniform(15, 25)
    elif anomaly_type == "voltage_drop":
        voltage[idx] -= np.random.uniform(20, 40)
    else:
        current[idx] *= np.random.uniform(2, 4)

    power[idx] = voltage[idx] * current[idx] / 100
    is_anomaly[idx] = 1

# датафрейм
df = pd.DataFrame({
    "timestamp": timestamps,
    "voltage": voltage,
    "current": current,
    "power": power,
    "temperature": temperature,
    "is_anomaly": is_anomaly
})

df = df.sort_values("timestamp")

# split
split_index = int(len(df) * 0.5)

df_train = df.iloc[:split_index]
df_stream = df.iloc[split_index:]

# сохраняем модели
df_train.to_csv("backend/train_data.csv", index=False)
df_stream.to_csv("backend/stream_data.csv", index=False)

print("Dataset generated successfully!")
print("Train rows:", len(df_train))
print("Stream rows:", len(df_stream))
