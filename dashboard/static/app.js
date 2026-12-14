const METRICS = {
  temperature: {
    label: "Temperature (°C)",
    unit: "°C",
    currentKey: "temperature_c",
    avgKey: "avg_temperature_c",
  },
  humidity: {
    label: "Humidity (%)",
    unit: "%",
    currentKey: "humidity",
    avgKey: "avg_humidity",
  },
  wind: {
    label: "Wind Speed (m/s)",
    unit: "m/s",
    currentKey: "wind_speed_mps",
    avgKey: "avg_wind_speed_mps",
  },
};

let latestPayload = null;
let activeMetric = "temperature";

function escapeHtml(value) {
  return String(value ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function formatTimestamp(iso) {
  if (!iso) return "N/A";
  const dt = new Date(iso);
  if (Number.isNaN(dt.getTime())) return iso;
  return dt.toLocaleString(undefined, {
    year: "numeric",
    month: "short",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function formatNum(value, digits = 1) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "--";
  }
  return Number(value).toFixed(digits);
}

function setLoading(isLoading) {
  const btn = document.getElementById("refresh-btn");
  const label = document.getElementById("refresh-label");
  const loadingBar = document.getElementById("loading-bar");

  btn.disabled = isLoading;
  btn.classList.toggle("loading", isLoading);
  label.textContent = isLoading ? "Refreshing..." : "Refresh";
  loadingBar.classList.toggle("hidden", !isLoading);
}

function showError(message) {
  const banner = document.getElementById("error-banner");
  const text = document.getElementById("error-message");
  const dot = document.getElementById("status-dot");

  text.textContent = message;
  banner.classList.remove("hidden");
  dot.className = "dot err";
}

function clearError() {
  document.getElementById("error-banner").classList.add("hidden");
}

function renderCityCards(cities) {
  const grid = document.getElementById("city-grid");
  if (!cities || cities.length === 0) {
    grid.innerHTML = '<div class="city-card"><p class="section-sub">No city records found in PostgreSQL.</p></div>';
    return;
  }

  grid.innerHTML = cities
    .map(({ city, current, daily_average: avg }) => {
      const temp = current ? `${formatNum(current.temperature_c, 1)}°C` : "--";
      const humidity = current ? `${current.humidity}%` : "--";
      const wind = current ? `${formatNum(current.wind_speed_mps, 2)} m/s` : "--";
      const mainCond = current?.weather_main || "No Data";
      const descCond = current?.weather_description || "Waiting for reading";
      const recordedAt = current ? formatTimestamp(current.recorded_at) : "No readings yet";

      const avgHtml = avg
        ? `
          <div><strong>Daily Avg (${escapeHtml(avg.weather_date)}):</strong> ${formatNum(avg.avg_temperature_c, 2)}°C</div>
          <div>Humidity ${formatNum(avg.avg_humidity, 1)}% · Wind ${formatNum(avg.avg_wind_speed_mps, 2)} m/s (n=${avg.reading_count})</div>
        `
        : "<div>Daily average not yet calculated</div>";

      return `
        <article class="city-card">
          <div class="city-card-head">
            <h3 class="city-name">${escapeHtml(city)}</h3>
            <span class="condition-badge">${escapeHtml(mainCond)}</span>
          </div>
          <div>
            <div class="temp-main">${temp}</div>
            <p class="condition-desc">${escapeHtml(descCond)}</p>
          </div>
          <div class="metrics-row">
            <div>
              <span class="metric-label">Humidity</span>
              <span class="metric-val">${humidity}</span>
            </div>
            <div>
              <span class="metric-label">Wind Speed</span>
              <span class="metric-val">${wind}</span>
            </div>
          </div>
          <div class="avg-box">${avgHtml}</div>
          <div class="card-time">Last reading: ${escapeHtml(recordedAt)}</div>
        </article>
      `;
    })
    .join("");
}

function renderChart(cities, metricKey) {
  const container = document.getElementById("chart-container");
  const cfg = METRICS[metricKey];
  if (!cities || cities.length === 0) {
    container.innerHTML = '<p class="section-sub">No chart data available.</p>';
    return;
  }

  const values = [];
  cities.forEach((entry) => {
    const cVal = entry.current ? Number(entry.current[cfg.currentKey]) : 0;
    const aVal = entry.daily_average ? Number(entry.daily_average[cfg.avgKey]) : 0;
    if (!Number.isNaN(cVal)) values.push(cVal);
    if (!Number.isNaN(aVal)) values.push(aVal);
  });

  const maxVal = Math.max(1, ...values) * 1.18;
  const width = 760;
  const height = 270;
  const padLeft = 48;
  const padRight = 20;
  const padTop = 24;
  const padBottom = 42;
  const plotW = width - padLeft - padRight;
  const plotH = height - padTop - padBottom;
  const groupW = plotW / cities.length;
  const barW = Math.min(34, groupW * 0.28);

  const gridLines = [0, 0.25, 0.5, 0.75, 1].map((ratio) => {
    const y = padTop + plotH * (1 - ratio);
    const val = (maxVal * ratio).toFixed(metricKey === "wind" ? 1 : 0);
    return `
      <line x1="${padLeft}" y1="${y}" x2="${width - padRight}" y2="${y}" stroke="#253451" stroke-dasharray="3 3" />
      <text x="${padLeft - 8}" y="${y + 4}" text-anchor="end" fill="#93a4bf" font-size="11">${val}</text>
    `;
  });

  const bars = cities.map((entry, idx) => {
    const cx = padLeft + groupW * idx + groupW / 2;
    const cVal = entry.current ? Number(entry.current[cfg.currentKey]) : null;
    const aVal = entry.daily_average ? Number(entry.daily_average[cfg.avgKey]) : null;

    const cH = cVal !== null && !Number.isNaN(cVal) ? (cVal / maxVal) * plotH : 0;
    const aH = aVal !== null && !Number.isNaN(aVal) ? (aVal / maxVal) * plotH : 0;
    const cY = padTop + plotH - cH;
    const aY = padTop + plotH - aH;

    const cLabel = cVal !== null && !Number.isNaN(cVal) ? cVal.toFixed(metricKey === "humidity" ? 0 : 1) : "--";
    const aLabel = aVal !== null && !Number.isNaN(aVal) ? aVal.toFixed(metricKey === "humidity" ? 0 : 1) : "--";

    return `
      <g>
        <rect x="${cx - barW - 3}" y="${cY}" width="${barW}" height="${cH}" rx="4" fill="#38bdf8">
          <title>${escapeHtml(entry.city)} Current: ${cLabel} ${cfg.unit}</title>
        </rect>
        <text x="${cx - barW / 2 - 3}" y="${cY - 5}" text-anchor="middle" fill="#e6edf7" font-size="11">${cLabel}</text>
        <rect x="${cx + 3}" y="${aY}" width="${barW}" height="${aH}" rx="4" fill="#818cf8">
          <title>${escapeHtml(entry.city)} Daily Avg: ${aLabel} ${cfg.unit}</title>
        </rect>
        <text x="${cx + barW / 2 + 3}" y="${aY - 5}" text-anchor="middle" fill="#c7d2fe" font-size="11">${aLabel}</text>
        <text x="${cx}" y="${height - 14}" text-anchor="middle" fill="#e6edf7" font-size="12" font-weight="600">${escapeHtml(entry.city)}</text>
      </g>
    `;
  });

  container.innerHTML = `
    <svg class="chart-svg" viewBox="0 0 ${width} ${height}" role="img" aria-label="City comparison chart for ${escapeHtml(cfg.label)}">
      ${gridLines.join("")}
      ${bars.join("")}
    </svg>
  `;
}

function renderAveragesTable(cities) {
  const tbody = document.getElementById("averages-tbody");
  const rows = (cities || []).filter((c) => c.daily_average);
  if (rows.length === 0) {
    tbody.innerHTML = '<tr><td colspan="8" class="empty-cell">No daily averages found in daily_weather_averages.</td></tr>';
    return;
  }

  tbody.innerHTML = rows
    .map(({ city, daily_average: avg }) => `
      <tr>
        <td><strong>${escapeHtml(city)}</strong></td>
        <td>${escapeHtml(avg.weather_date)}</td>
        <td>${formatNum(avg.avg_temperature_c, 2)}</td>
        <td>${formatNum(avg.min_temperature_c, 2)} / ${formatNum(avg.max_temperature_c, 2)}</td>
        <td>${formatNum(avg.avg_humidity, 1)}</td>
        <td>${formatNum(avg.avg_wind_speed_mps, 2)}</td>
        <td>${avg.reading_count}</td>
        <td>${escapeHtml(formatTimestamp(avg.calculated_at))}</td>
      </tr>
    `)
    .join("");
}

function renderReadingsTable(readings) {
  const tbody = document.getElementById("readings-tbody");
  if (!readings || readings.length === 0) {
    tbody.innerHTML = '<tr><td colspan="6" class="empty-cell">No weather readings found in weather_readings.</td></tr>';
    return;
  }

  tbody.innerHTML = readings
    .map((r) => `
      <tr>
        <td><strong>${escapeHtml(r.city)}</strong></td>
        <td>${formatNum(r.temperature_c, 2)}</td>
        <td>${r.humidity}</td>
        <td>${formatNum(r.wind_speed_mps, 2)}</td>
        <td>${escapeHtml(r.weather_main || "")}${r.weather_description ? ` (${escapeHtml(r.weather_description)})` : ""}</td>
        <td>${escapeHtml(formatTimestamp(r.recorded_at))}</td>
      </tr>
    `)
    .join("");
}

async function loadWeather() {
  setLoading(true);
  clearError();

  try {
    const response = await fetch("/api/weather", { cache: "no-store" });
    const data = await response.json();
    if (!response.ok) {
      throw new Error(data.error || `Request failed (${response.status})`);
    }

    latestPayload = data;
    renderCityCards(data.cities);
    renderChart(data.cities, activeMetric);
    renderAveragesTable(data.cities);
    renderReadingsTable(data.recent_readings);

    const dot = document.getElementById("status-dot");
    dot.className = "dot ok";
    document.getElementById("last-updated-text").textContent =
      `Data last updated: ${formatTimestamp(data.last_reading_at)}`;
    document.getElementById("avg-updated-text").textContent = data.last_average_at
      ? `Averages calculated: ${formatTimestamp(data.last_average_at)}`
      : "";
  } catch (err) {
    showError(err.message || "Unexpected error fetching weather data.");
    document.getElementById("last-updated-text").textContent = "Update failed";
  } finally {
    setLoading(false);
  }
}

document.getElementById("refresh-btn").addEventListener("click", loadWeather);

document.querySelectorAll(".tab-btn").forEach((btn) => {
  btn.addEventListener("click", () => {
    document.querySelectorAll(".tab-btn").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    activeMetric = btn.dataset.metric;
    if (latestPayload) {
      renderChart(latestPayload.cities, activeMetric);
    }
  });
});

loadWeather();
