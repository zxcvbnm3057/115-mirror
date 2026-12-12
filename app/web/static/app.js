(() => {
  "use strict";

  const themeToggle = document.getElementById("theme-toggle");
  if (themeToggle) {
    const current = () => document.documentElement.dataset.theme || "dark";
    themeToggle.textContent = current() === "light" ? "☀️" : "🌙";
    themeToggle.addEventListener("click", () => {
      const next = current() === "light" ? "dark" : "light";
      document.documentElement.dataset.theme = next;
      localStorage.setItem("nasb-theme", next);
      themeToggle.textContent = next === "light" ? "☀️" : "🌙";
    });
  }

  document.querySelectorAll("form[data-confirm]").forEach((form) => {
    form.addEventListener("submit", (event) => {
      const message = form.getAttribute("data-confirm") || "确认继续？";
      if (!window.confirm(message)) {
        event.preventDefault();
      }
    });
  });

  document.querySelectorAll("[data-autosubmit]").forEach((element) => {
    element.addEventListener("change", () => {
      if (element.form) {
        element.form.submit();
      }
    });
  });

  const poll = document.querySelector("[data-running-poll]");
  const body = document.getElementById("running-body");
  if (poll && body) {
    let timer = null;
    const statuses = JSON.parse(poll.dataset.jobStatuses || "{}");
    const kinds = JSON.parse(poll.dataset.jobKinds || "{}");
    const phases = { ...statuses, ...JSON.parse(poll.dataset.jobPhases || "{}") };
    const timeZone = poll.dataset.timezone || "Asia/Shanghai";
    const dateFormat = new Intl.DateTimeFormat("zh-CN", {
      timeZone, year: "numeric", month: "2-digit", day: "2-digit",
      hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false,
    });
    const label = (code, labels) => Object.prototype.hasOwnProperty.call(labels, code) ? labels[code] : code;
    const esc = (value) =>
      String(value ?? "").replace(/[&<>"']/g, (ch) => ({
        "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
      }[ch]));
    const fmtBytes = (n) => {
      if (n === null || n === undefined) return "-";
      if (n < 1024) return `${n} B`;
      if (n < 1048576) return `${(n / 1024).toFixed(1)} KiB`;
      if (n < 1073741824) return `${(n / 1048576).toFixed(1)} MiB`;
      return `${(n / 1073741824).toFixed(1)} GiB`;
    };
    const fmtEta = (seconds) => {
      if (seconds === null || seconds === undefined) return "—";
      const total = Math.max(0, Math.round(seconds));
      if (total < 60) return `${total} 秒`;
      if (total < 3600) return `${Math.floor(total / 60)} 分 ${total % 60} 秒`;
      return `${Math.floor(total / 3600)} 小时 ${Math.floor((total % 3600) / 60)} 分`;
    };
    const rateCell = (job) => {
      if (!job.rate_bps || job.rate_bps <= 0) return "—";
      const direction = job.kind === "backup" ? "上传" : job.kind === "restore" ? "下载" : "速率";
      let text = `${esc(direction)} ${esc(fmtBytes(job.rate_bps))}/s`;
      if (job.eta_seconds !== null && job.eta_seconds !== undefined) {
        text += `<br><span class="muted">剩余 ${esc(fmtEta(job.eta_seconds))}</span>`;
      }
      return text;
    };
    const progressCell = (job) => {
      if (!job.total) return job.done ? esc(fmtBytes(job.done)) : "—";
      if (job.total <= 1048576) return `${esc(job.done)} / ${esc(job.total)}`;
      const pct = Math.max(0, Math.min(100, Math.floor((job.done * 100) / job.total)));
      return `<div class="progress-line">${esc(fmtBytes(job.done))} / ${esc(fmtBytes(job.total))} · ${pct}%</div>` +
        `<progress class="progress" max="${job.total}" value="${job.done}"></progress>`;
    };
    const render = (jobs) => {
      if (!jobs.length) {
        body.innerHTML = '<tr><td colspan="9" class="muted">当前没有任务记录。备份、恢复或维护任务启动后会在这里显示。</td></tr>';
        return;
      }
      body.innerHTML = jobs.map((job) => {
        const started = dateFormat.format(new Date(job.started_at * 1000));
        const status = esc(job.status).toLowerCase();
        const progress = progressCell(job);
        return `<tr><td><code class="tiny">${esc(job.job_id)}</code></td><td>${esc(job.repo_id)}</td>` +
          `<td>${esc(label(job.kind, kinds))}</td><td>${esc(label(job.phase, phases))}</td>` +
          `<td><span class="badge ${status}" title="${esc(job.status)}">${esc(label(job.status, statuses))}</span></td>` +
          `<td>${progress}</td><td class="small">${rateCell(job)}</td>` +
          `<td class="small">${esc(job.error || job.message)}</td>` +
          `<td class="small">${esc(started)}</td></tr>`;
      }).join("");
    };
    const refresh = async () => {
      try {
        const response = await fetch("/api/running", { credentials: "same-origin" });
        if (response.ok) {
          const payload = await response.json();
          render(payload.jobs || []);
        }
      } catch (error) {
        /* transient; retry on next interval */
      }
      timer = window.setTimeout(refresh, 2000);
    };
    timer = window.setTimeout(refresh, 2000);
    window.addEventListener("beforeunload", () => window.clearTimeout(timer));
  }
})();
