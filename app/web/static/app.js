(() => {
  "use strict";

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
    const label = (code, labels) => Object.prototype.hasOwnProperty.call(labels, code) ? labels[code] : code;
    const esc = (value) =>
      String(value ?? "").replace(/[&<>"']/g, (ch) => ({
        "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
      }[ch]));
    const render = (jobs) => {
      if (!jobs.length) {
        body.innerHTML = '<tr><td colspan="8" class="muted">当前没有任务记录。备份、恢复或维护任务启动后会在这里显示。</td></tr>';
        return;
      }
      body.innerHTML = jobs.map((job) => {
        const started = new Date(job.started_at * 1000).toLocaleString();
        const status = esc(job.status).toLowerCase();
        const progress = job.total ? `${job.done} / ${job.total}` : String(job.done);
        return `<tr><td><code class="tiny">${esc(job.job_id)}</code></td><td>${esc(job.repo_id)}</td>` +
          `<td>${esc(label(job.kind, kinds))}</td><td>${esc(label(job.phase, phases))}</td>` +
          `<td><span class="badge ${status}" title="${esc(job.status)}">${esc(label(job.status, statuses))}</span></td>` +
          `<td>${progress}</td><td class="small">${esc(job.error || job.message)}</td>` +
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
