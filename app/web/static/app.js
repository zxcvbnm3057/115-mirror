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

  // Empty fields expose a suggested value through their placeholder.  Pressing
  // Tab accepts it, matching the "hint" workflow used by the task form.
  document.querySelectorAll("input[data-hint]").forEach((input) => {
    input.addEventListener("keydown", (event) => {
      if (
        event.key !== "Tab" || event.shiftKey || event.ctrlKey ||
        event.altKey || event.metaKey || input.value.trim() !== ""
      ) {
        return;
      }
      const hint = input.dataset.hint || "";
      if (!hint) return;
      input.value = hint;
      input.dispatchEvent(new Event("input", { bubbles: true }));
      input.dispatchEvent(new Event("change", { bubbles: true }));
    });
  });

  const initSnapshotTrees = () => {
    const esc = (value) =>
      String(value ?? "").replace(/[&<>"']/g, (ch) => ({
        "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
      }[ch]));
    const fmtBytes = (n) => {
      if (n === null || n === undefined) return "";
      if (n < 1024) return `${n} B`;
      if (n < 1048576) return `${(n / 1024).toFixed(1)} KiB`;
      if (n < 1073741824) return `${(n / 1048576).toFixed(1)} MiB`;
      return `${(n / 1073741824).toFixed(1)} GiB`;
    };
    document.querySelectorAll("[data-snapshot-tree]").forEach((root) => {
      const repo = root.dataset.repo || "";
      const snapshot = root.dataset.snapshot || "";
      const list = root.querySelector("[data-tree-list]");
      if (!repo || !snapshot || !list) return;
      const status = root.querySelector("[data-tree-status]");
      const download = root.querySelector("[data-tree-download]");
      const refresh = root.querySelector("[data-tree-refresh]");
      const pathInput = root.closest("main")?.querySelector('input[name="path"]');
      const enc = encodeURIComponent;
      const fileHref = (path) =>
        `/restore/download?repo=${enc(repo)}&snapshot=${enc(snapshot)}&path=${enc(path)}`;
      const dirHref = (path) =>
        `/snapshots/${enc(repo)}/download?snapshot_id=${enc(snapshot)}&path=${enc(path)}`;
      let currentPath = root.dataset.path || "/";
      const setPath = (path) => {
        currentPath = path || "/";
        root.dataset.path = currentPath;
        if (download) download.href = dirHref(currentPath);
        if (pathInput) pathInput.value = currentPath;
      };
      const setStatus = (text, error = false) => {
        if (!status) return;
        status.textContent = text;
        status.className = error ? "error-text small" : "muted small";
      };
      const makeNode = (item) => {
        const li = document.createElement("li");
        if (item.type === "DIRECTORY") {
          li.className = "tree-dir";
          const details = document.createElement("details");
          const summary = document.createElement("summary");
          const name = document.createElement("span");
          name.className = "tree-name";
          name.textContent = `📁 ${item.name}`;
          const zip = document.createElement("a");
          zip.className = "button tiny tree-action";
          zip.textContent = "ZIP";
          zip.href = dirHref(item.path);
          summary.append(name, zip);
          details.append(summary);
          const children = document.createElement("ul");
          children.className = "dir-tree";
          details.append(children);
          details.addEventListener("toggle", () => {
            setPath(item.path);
            if (details.open && children.dataset.loaded !== "1") {
              children.dataset.loaded = "1";
              void load(item.path, children);
            }
          });
          li.append(details);
        } else {
          li.className = "tree-file";
          const icon = item.type === "SYMLINK" ? "🔗" : "📄";
          const name = document.createElement("span");
          name.className = "tree-name";
          name.textContent = `${icon} ${item.name}`;
          const meta = document.createElement("span");
          meta.className = "tree-meta";
          meta.textContent = item.type === "SYMLINK"
            ? `→ ${item.link_target || ""}`
            : fmtBytes(item.size);
          const get = document.createElement("a");
          get.className = "button tiny tree-action";
          get.textContent = "下载";
          get.href = fileHref(item.path);
          li.append(name, meta, get);
        }
        return li;
      };
      const load = async (path, container) => {
        setStatus("正在加载目录…");
        try {
          const response = await fetch(
            `/api/snapshots/${enc(repo)}/tree?snapshot_id=${enc(snapshot)}&path=${enc(path)}`,
            { credentials: "same-origin" }
          );
          const payload = await response.json().catch(() => ({}));
          if (!response.ok) {
            throw new Error(payload.message || payload.detail || `HTTP ${response.status}`);
          }
          container.replaceChildren();
          const items = payload.items || [];
          if (!items.length) {
            const empty = document.createElement("li");
            empty.className = "muted small";
            empty.textContent = "空目录";
            container.append(empty);
          } else {
            items.forEach((item) => container.append(makeNode(item)));
          }
          setStatus(`共 ${items.length} 项`);
        } catch (error) {
          container.replaceChildren();
          setStatus(`加载失败：${error.message || error}`, true);
        }
      };
      setPath(currentPath);
      refresh?.addEventListener("click", () => {
        list.replaceChildren();
        void load(currentPath, list);
      });
      void load(currentPath, list);
    });
  };

  initSnapshotTrees();

  document.querySelectorAll("[data-reveal-key]").forEach((button) => {
    const value = document.getElementById("dataset-key-value");
    const copy = button.parentElement?.querySelector("[data-copy-key]");
    let keyHex = "";
    const render = (hidden) => {
      if (!value) return;
      value.textContent = hidden ? "••••••••" : keyHex;
      value.dataset.hidden = hidden ? "1" : "0";
      button.textContent = hidden ? "显示" : "隐藏";
      if (copy) copy.hidden = hidden || !keyHex;
    };
    button.addEventListener("click", async () => {
      if (!keyHex) {
        const url = new URL(button.dataset.url || "/api/dataset-key", window.location.origin);
        url.searchParams.set("dataset", button.dataset.dataset || "");
        try {
          const response = await fetch(url, { credentials: "same-origin" });
          const payload = await response.json().catch(() => ({}));
          if (!response.ok) throw new Error(payload.message || payload.detail || `HTTP ${response.status}`);
          keyHex = payload.key_hex || "";
          if (!keyHex) throw new Error("empty key");
        } catch (error) {
          value.textContent = `读取失败：${error.message || error}`;
          value.dataset.hidden = "0";
          return;
        }
      }
      render(value.dataset.hidden !== "1");
    });
    copy?.addEventListener("click", async () => {
      if (!keyHex) return;
      try {
        await navigator.clipboard.writeText(keyHex);
        copy.textContent = "已复制";
        window.setTimeout(() => { copy.textContent = "复制"; }, 1200);
      } catch (error) {
        window.prompt("复制密钥", keyHex);
      }
    });
  });

  const initTaskForm = () => {
    const form = document.getElementById("new-task-form");
    if (!form) return;
    const datasetSelect = form.querySelector("[data-dataset-select]");
    const nameInput = form.querySelector("[data-task-name]");
    const subdirInput = form.querySelector("[data-subdir-input]");
    const breadcrumb = document.getElementById("subdir-breadcrumb");
    const dirList = document.getElementById("subdir-list");
    const keyState = document.getElementById("dataset-key-state");
    let configuredDatasets = [];
    try {
      configuredDatasets = JSON.parse(
        keyState?.dataset.configuredDatasets || "[]"
      );
    } catch (error) {
      configuredDatasets = [];
    }

    const currentPath = () => (subdirInput?.value || "").trim().replace(/^\/+|\/+$/g, "");
    const selectedDataset = () => (datasetSelect?.value || "").trim();

    const updateKeyState = () => {
      if (!keyState) return;
      const dataset = selectedDataset();
      if (!dataset) {
        keyState.textContent = "请选择数据集后填写或沿用已有加密密钥。";
        keyState.className = "field-help";
      } else if (configuredDatasets.includes(dataset)) {
        keyState.textContent = "该数据集已配置加密密钥，密钥输入框可以留空。";
        keyState.className = "field-help ok-text";
      } else {
        keyState.textContent = "该数据集尚未配置加密密钥，本次创建必须填写。";
        keyState.className = "field-help warn-text";
      }
    };

    const updateNameHint = () => {
      if (!nameInput) return;
      const dataset = selectedDataset();
      const hint = dataset ? dataset.split("/").pop() : "备份任务";
      nameInput.dataset.hint = hint;
      if (!nameInput.value.trim()) {
        nameInput.placeholder = dataset ? `默认：${hint}` : "例如：照片备份";
      }
    };

    const setSubdir = (path) => {
      if (!subdirInput) return;
      subdirInput.value = path || "";
      void loadSubdirs(path || "");
    };

    const renderBreadcrumb = (path) => {
      if (!breadcrumb) return;
      breadcrumb.replaceChildren();
      const addCrumb = (label, target, current) => {
        const button = document.createElement("button");
        button.type = "button";
        button.className = "crumb" + (current ? " current" : "");
        button.textContent = label;
        button.disabled = current;
        button.addEventListener("click", () => setSubdir(target));
        breadcrumb.appendChild(button);
      };
      addCrumb("数据集根目录", "", path === "");
      let accumulated = "";
      path.split("/").filter(Boolean).forEach((part) => {
        accumulated = accumulated ? `${accumulated}/${part}` : part;
        const separator = document.createElement("span");
        separator.className = "crumb-sep";
        separator.textContent = "›";
        breadcrumb.appendChild(separator);
        addCrumb(part, accumulated, accumulated === path);
      });
    };

    const renderDirectories = (entries) => {
      if (!dirList) return;
      dirList.replaceChildren();
      if (!entries.length) {
        const empty = document.createElement("span");
        empty.className = "muted small";
        empty.textContent = "该目录下没有子目录。";
        dirList.appendChild(empty);
        return;
      }
      entries.forEach((entry) => {
        const button = document.createElement("button");
        button.type = "button";
        button.className = "dir-chip";
        button.textContent = `📁 ${entry.name}`;
        button.title = entry.path;
        button.addEventListener("click", () => setSubdir(entry.path));
        dirList.appendChild(button);
      });
    };

    const loadSubdirs = async (path) => {
      if (!breadcrumb || !dirList) return;
      const dataset = selectedDataset();
      if (!dataset) {
        breadcrumb.replaceChildren();
        const hint = document.createElement("span");
        hint.className = "muted small";
        hint.textContent = "选择数据集后可浏览子目录。";
        breadcrumb.appendChild(hint);
        dirList.replaceChildren();
        return;
      }
      const message = document.createElement("span");
      message.className = "muted small";
      message.textContent = "正在读取目录…";
      dirList.replaceChildren(message);
      try {
        const url = `/api/zfs/subdirs?dataset=${encodeURIComponent(dataset)}&path=${encodeURIComponent(path)}`;
        const response = await fetch(url, { credentials: "same-origin" });
        const payload = await response.json().catch(() => ({}));
        if (!response.ok) {
          throw new Error(payload.message || payload.detail || `HTTP ${response.status}`);
        }
        if (subdirInput) subdirInput.value = payload.path || "";
        renderBreadcrumb(payload.path || "");
        renderDirectories(payload.entries || []);
      } catch (error) {
        breadcrumb.replaceChildren();
        const failed = document.createElement("span");
        failed.className = "error-text small";
        failed.textContent = `无法读取子目录：${error.message || error}`;
        breadcrumb.appendChild(failed);
        dirList.replaceChildren();
      }
    };

    if (datasetSelect) {
      datasetSelect.addEventListener("change", () => {
        updateNameHint();
        updateKeyState();
        setSubdir("");
      });
    }
    if (subdirInput) {
      subdirInput.addEventListener("change", () => {
        void loadSubdirs(currentPath());
      });
    }

    updateNameHint();
    updateKeyState();
    if (selectedDataset()) {
      void loadSubdirs(currentPath());
    }
  };

  initTaskForm();

  const poll = document.querySelector("[data-running-poll]");
  const body = document.getElementById("running-body");
  if (poll && body) {
    const statuses = JSON.parse(poll.dataset.jobStatuses || "{}");
    const kinds = JSON.parse(poll.dataset.jobKinds || "{}");
    const phases = { ...statuses, ...JSON.parse(poll.dataset.jobPhases || "{}") };
    const timeZone = poll.dataset.timezone || "Asia/Shanghai";
    const dateFormat = new Intl.DateTimeFormat("zh-CN", {
      timeZone, year: "numeric", month: "2-digit", day: "2-digit",
      hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false,
    });
    const stageOrder = ["SCAN_HASH", "PACK", "UPLOAD"];
    const stageLabels = { SCAN_HASH: "扫描 + Hash", PACK: "打包", UPLOAD: "上传" };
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
    const stageCell = (job) => {
      if (job.kind !== "backup" || !job.metrics || !job.metrics.stages) {
        return progressCell(job) +
          `<div class="muted small">${esc(label(job.phase, phases))}</div>`;
      }
      const stages = job.metrics.stages;
      const scanComplete = job.metrics.scan_complete === true;
      return `<div class="stage-list">` + stageOrder.map((key) => {
        const stage = stages[key] || {};
        const done = Number(stage.done || 0);
        const total = Number(stage.total || 0);
        const state = stage.state || "pending";
        const pct = total > 0 ? Math.max(0, Math.min(100, Math.floor((done * 100) / total))) : 0;
        const uploadWaitingTotal = key === "UPLOAD" && !scanComplete;
        let meta = "等待中";
        if (uploadWaitingTotal) {
          meta = `已上传 ${fmtBytes(done)} · 计算中`;
        } else if (stage.unit === "entries") {
          meta = total > 0 ? `${done} / ${total} 项 · ${pct}%` : `${done} 项`;
        } else if (total > 0 && done < total) meta = `${fmtBytes(done)} / ${fmtBytes(total)} · ${pct}%`;
        else if (total > 0) meta = `${fmtBytes(done)}（完成）`;
        else if (done > 0) meta = `${fmtBytes(done)}（进行中）`;
        else if (state === "done") meta = "完成";
        if (stage.rate_bps > 0 && state === "running" && stage.unit === "bytes") meta += ` · ${fmtBytes(stage.rate_bps)}/s`;
        if (key === "UPLOAD" && scanComplete && stage.eta_seconds !== null && stage.eta_seconds !== undefined) {
          meta += ` · 剩余 ${fmtEta(stage.eta_seconds)}`;
        }
        if (stage.message) meta += ` · ${esc(stage.message)}`;
        return `<div class="stage-row stage-${esc(state)}">` +
          `<span class="stage-name">${esc(stage.label || stageLabels[key] || key)}</span>` +
          `<span class="stage-meta">${meta}</span>` +
          `<progress class="stage-progress" max="100"${total > 0 && !uploadWaitingTotal ? ` value="${pct}"` : ""}></progress>` +
          `</div>`;
      }).join("") + `</div>`;
    };
    const progressCell = (job) => {
      if (!job.total) return job.done ? esc(fmtBytes(job.done)) : "—";
      if (job.total <= 1048576) return `${esc(job.done)} / ${esc(job.total)}`;
      const pct = Math.max(0, Math.min(100, Math.floor((job.done * 100) / job.total)));
      return `<div class="progress-line">${esc(fmtBytes(job.done))} / ${esc(fmtBytes(job.total))} · ${pct}%</div>` +
        `<progress class="progress" max="${job.total}" value="${job.done}"></progress>`;
    };
    const rateCell = (job) => {
      const upload = job.kind === "backup" ? job.metrics?.stages?.UPLOAD : null;
      const scanComplete = job.kind !== "backup" || job.metrics?.scan_complete === true;
      const rate = upload && upload.rate_bps > 0 ? upload.rate_bps : job.rate_bps;
      if (job.kind === "backup" && !scanComplete) {
        const uploadRate = rate > 0 ? `上传 ${esc(fmtBytes(rate))}/s<br>` : "";
        return `${uploadRate}<span class="muted">预计剩余 计算中</span>`;
      }
      if (!rate || rate <= 0) {
        if (job.kind === "backup") {
          return `<span class="muted">预计剩余 计算中</span>`;
        }
        return "—";
      }
      const direction = job.kind === "backup" ? "上传" : job.kind === "restore" ? "下载" : "速率";
      let text = `${esc(direction)} ${esc(fmtBytes(rate))}/s`;
      let eta = job.eta_seconds;
      if (upload && upload.total > upload.done && upload.rate_bps > 0) {
        eta = (upload.total - upload.done) / upload.rate_bps;
      }
      if (eta !== null && eta !== undefined) {
        text += `<br><span class="muted">剩余 ${esc(fmtEta(eta))}</span>`;
      } else if (job.kind === "backup" && scanComplete) {
        text += `<br><span class="muted">预计剩余 计算中</span>`;
      }
      return text;
    };
    const render = (jobs) => {
      if (!jobs.length) {
        body.innerHTML = '<tr><td colspan="7" class="muted">当前没有任务记录。备份、恢复或维护任务启动后会在这里显示。</td></tr>';
        return;
      }
      body.innerHTML = jobs.map((job) => {
        const started = dateFormat.format(new Date(job.started_at * 1000));
        const status = esc(job.status).toLowerCase();
        return `<tr><td><code class="tiny">${esc(job.job_id)}</code></td><td>${esc(job.repo_id)}</td>` +
          `<td>${esc(label(job.kind, kinds))}</td>` +
          `<td><span class="badge ${status}" title="${esc(job.status)}">${esc(label(job.status, statuses))}</span>` +
          (job.metrics && job.metrics.resumed ? ` <span class="badge info">续传</span>` : "") +
          (job.metrics && job.metrics.deferred_snapshot ? ` <span class="badge info">排队快照</span>` : "") +
          (job.error ? `<div class="job-error small" title="${esc(job.error)}">${esc(job.error)}</div>` : "") +
          `</td>` +
          `<td>${stageCell(job)}</td><td class="small">${rateCell(job)}</td>` +
          `<td class="small">${esc(started)}</td></tr>`;
      }).join("");
    };

    const connection = document.getElementById("running-connection");
    let socket = null;
    let reconnectTimer = null;
    let pollTimer = null;
    let failures = 0;
    let closing = false;
    const setConnection = (text, kind) => {
      if (!connection) return;
      connection.textContent = text;
      connection.className = `conn-state ${kind || ""}`.trim();
    };
    const refresh = async () => {
      try {
        const response = await fetch("/api/running", { credentials: "same-origin" });
        if (response.ok) {
          const payload = await response.json();
          render(payload.jobs || []);
        }
      } catch (error) {
        /* retry on next interval */
      }
    };
    const startPolling = () => {
      if (pollTimer !== null) return;
      void refresh();
      pollTimer = window.setInterval(refresh, 1000);
    };
    const stopPolling = () => {
      if (pollTimer === null) return;
      window.clearInterval(pollTimer);
      pollTimer = null;
    };
    const connect = () => {
      if (closing) return;
      const scheme = window.location.protocol === "https:" ? "wss:" : "ws:";
      const url = `${scheme}//${window.location.host}${poll.dataset.wsUrl || "/ws/running"}`;
      try {
        socket = new WebSocket(url);
      } catch (error) {
        failures += 1;
        startPolling();
        return;
      }
      socket.addEventListener("open", () => {
        failures = 0;
        stopPolling();
        setConnection("实时连接已建立", "ok");
      });
      socket.addEventListener("message", (event) => {
        try {
          const payload = JSON.parse(event.data);
          render(payload.jobs || []);
        } catch (error) {
          /* ignore malformed frame; next frame replaces it */
        }
      });
      socket.addEventListener("error", () => {
        if (socket) socket.close();
      });
      socket.addEventListener("close", () => {
        if (closing) return;
        failures += 1;
        setConnection("实时连接中断，正在重连（已切换轮询）", "warn");
        startPolling();
        const delay = Math.min(5000, 500 * failures);
        reconnectTimer = window.setTimeout(connect, delay);
      });
    };
    connect();
    window.addEventListener("beforeunload", () => {
      closing = true;
      stopPolling();
      if (reconnectTimer !== null) window.clearTimeout(reconnectTimer);
      if (socket) socket.close();
    });
  }
})();
