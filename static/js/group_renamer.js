/* Group Name Changer page (supports Single & Multi Group with Select All) */
(function () {
  const { api, on, toast, showAlert, hideAlert, escapeHtml, statusPillClass, humanStatus, attachLiveConsole } = window.IGPanel;

  let accounts = [];
  let groups = [];
  const selectedIds = new Set();
  let minRenameDelay = 30;
  let defaultRenameDelay = 60;

  function renderAccounts() {
    const sel = document.getElementById("grAccountSelect");
    if (!accounts.length) {
      sel.innerHTML = '<option value="">No accounts connected</option>';
      return;
    }
    sel.innerHTML = accounts
      .map(
        (a) =>
          `<option value="${a.id}" ${a.is_active ? "selected" : ""}>@${escapeHtml(a.username)} (${escapeHtml(humanStatus(a.status))})</option>`
      )
      .join("");
  }

  function updateSelectionSummary() {
    const total = groups.length;
    const count = selectedIds.size;
    const hasGroups = total > 0;
    const allSelected = hasGroups && count === total;

    document.getElementById("grSelectedCount").textContent = count;
    document.getElementById("grTotalGroupsText").textContent = `${total} group(s) loaded`;

    const allCb = document.getElementById("grSelectAll");
    allCb.disabled = !hasGroups;
    allCb.checked = allSelected;
    allCb.indeterminate = hasGroups && count > 0 && !allSelected;

    const allBtn = document.getElementById("grSelectAllBtn");
    allBtn.disabled = !hasGroups;
    allBtn.textContent = allSelected ? "Deselect All" : `Select All (${total})`;

    const nameEl = document.getElementById("grSelectedName");
    const idEl = document.getElementById("grSelectedId");
    if (count === 0) {
      nameEl.textContent = "No group selected";
      idEl.textContent = "Check one or more groups on the left";
    } else if (count === 1) {
      const onlyId = Array.from(selectedIds)[0];
      const grp = groups.find((g) => g.id === onlyId);
      nameEl.textContent = grp ? grp.name : `Group ${onlyId}`;
      idEl.textContent = `ID: ${onlyId}`;
    } else {
      nameEl.textContent = `${count} groups selected`;
      const preview = Array.from(selectedIds)
        .slice(0, 3)
        .map((id) => {
          const g = groups.find((x) => x.id === id);
          return g ? g.name : id;
        })
        .join(", ");
      idEl.textContent = count > 3 ? `${preview} + ${count - 3} more` : preview;
    }

    updateMetrics();
  }

  function updateMetrics() {
    const pill = document.getElementById("grStatusPill");
    const stopBtn = document.getElementById("grStopBtn");
    let activeCount = 0;
    let totalRenames = 0;
    let totalErrors = 0;
    let selectedActive = 0;

    groups.forEach((g) => {
      const t = g.rename_task;
      if (!t) return;
      totalRenames += t.sent_count ?? 0;
      totalErrors += t.error_count ?? 0;
      if (t.is_active) {
        activeCount++;
        if (selectedIds.has(g.id)) selectedActive++;
      }
    });

    document.getElementById("grActiveCount").textContent = activeCount;
    document.getElementById("grRenameCount").textContent = totalRenames;
    document.getElementById("grErrorCount").textContent = totalErrors;
    stopBtn.disabled = selectedActive === 0 && activeCount === 0;

    if (activeCount > 0) {
      pill.className = "pill pill-success";
      pill.textContent = `${activeCount} Running`;
    } else if (totalErrors > 0) {
      pill.className = "pill pill-danger";
      pill.textContent = "Errors";
    } else {
      pill.className = "pill pill-muted";
      pill.textContent = "Idle";
    }
  }

  function renderGroups() {
    const list = document.getElementById("grGroupList");
    if (!groups.length) {
      list.innerHTML = '<div class="empty-cell">No group conversations found.</div>';
      updateSelectionSummary();
      return;
    }
    list.innerHTML = groups
      .map((g) => {
        const isSel = selectedIds.has(g.id);
        const task = g.rename_task;
        const badge = task
          ? `<span class="pill ${statusPillClass(task.status)}">${escapeHtml(humanStatus(task.status))} (${task.sent_count}/${task.max_messages === 0 ? "∞" : task.max_messages})</span>`
          : `<span class="pill pill-muted">${g.member_count} members</span>`;
        const errHtml =
          task && task.last_error
            ? `<div class="text-danger" style="font-size:11px; margin-top:2px;">${escapeHtml(task.last_error)}</div>`
            : "";
        return `
          <label class="group-option ${isSel ? "selected" : ""}" data-gr-row="${escapeHtml(g.id)}">
            <div style="display:flex; align-items:center; gap:10px; min-width:0; flex:1;">
              <input type="checkbox" class="gr-row-check" data-id="${escapeHtml(g.id)}" ${isSel ? "checked" : ""} style="width:16px; height:16px; accent-color:var(--accent); flex-shrink:0;" />
              <div style="min-width:0;">
                <div style="font-weight:600; overflow:hidden; text-overflow:ellipsis; white-space:nowrap;">${escapeHtml(g.name)}</div>
                <div class="mono muted">ID: ${escapeHtml(g.id)}</div>
                ${errHtml}
              </div>
            </div>
            ${badge}
          </label>`;
      })
      .join("");

    list.querySelectorAll(".gr-row-check").forEach((cb) => {
      cb.addEventListener("change", () => {
        const id = cb.getAttribute("data-id");
        if (cb.checked) selectedIds.add(id);
        else selectedIds.delete(id);
        const row = cb.closest(".group-option");
        if (row) row.classList.toggle("selected", cb.checked);
        updateSelectionSummary();
      });
    });

    updateSelectionSummary();
  }

  function syncUnlimitedUI() {
    const unlimited = document.getElementById("grUnlimited").checked;
    const input = document.getElementById("grMaxRenames");
    input.disabled = unlimited;
    if (unlimited) input.value = "0";
    else if (Number(input.value) <= 0) input.value = "10";
  }

  async function fetchGroups() {
    const alertEl = document.getElementById("grFetchAlert");
    hideAlert(alertEl);
    const accountId = document.getElementById("grAccountSelect").value;
    if (!accountId) {
      showAlert(alertEl, "Connect an Instagram account on the Accounts page first.", "error");
      return;
    }
    const btn = document.getElementById("grFetchBtn");
    btn.disabled = true;
    btn.textContent = "Fetching…";
    try {
      const res = await api(`/api/groups?account_id=${encodeURIComponent(accountId)}&include_all=0`);
      groups = res.groups || [];
      const validIds = new Set(groups.map((g) => g.id));
      Array.from(selectedIds).forEach((id) => {
        if (!validIds.has(id)) selectedIds.delete(id);
      });
      renderGroups();
      toast(`Loaded ${groups.length} group(s).`, "success");
    } catch (err) {
      showAlert(alertEl, err.message, "error");
      toast(err.message, "error");
    } finally {
      btn.disabled = false;
      btn.textContent = "Fetch Groups";
    }
  }

  on("task_update", (task) => {
    if (task.task_type !== "rename") return;
    const grp = groups.find((g) => g.id === task.thread_id);
    if (grp) {
      grp.rename_task = task;
      if (task.thread_title) grp.name = task.thread_title;
      renderGroups();
    } else {
      updateMetrics();
    }
  });

  document.addEventListener("DOMContentLoaded", async () => {
    const liveConsole = attachLiveConsole(
      document.getElementById("grLogConsole"),
      document.getElementById("grClearLogsBtn")
    );

    try {
      const overview = await api("/api/overview");
      accounts = overview.accounts || [];
      minRenameDelay = overview.settings.min_rename_delay_seconds || overview.limits.min_rename_delay_seconds || 30;
      defaultRenameDelay = Math.max(minRenameDelay, overview.settings.default_rename_delay_seconds || 60);

      document.getElementById("grRenameDelay").min = minRenameDelay;
      document.getElementById("grRenameDelay").value = defaultRenameDelay;
      document.getElementById("grMinDelayHint").textContent = `Minimum ${minRenameDelay}s enforced`;
      renderAccounts();
      if (liveConsole) liveConsole.setLogs(overview.recent_logs || []);
    } catch (err) {
      toast(err.message, "error");
    }

    syncUnlimitedUI();
    document.getElementById("grUnlimited").addEventListener("change", syncUnlimitedUI);
    document.getElementById("grFetchBtn").addEventListener("click", fetchGroups);

    document.getElementById("grAccountSelect").addEventListener("change", () => {
      groups = [];
      selectedIds.clear();
      renderGroups();
    });

    document.getElementById("grSelectAll").addEventListener("change", (e) => {
      selectedIds.clear();
      if (e.target.checked) groups.forEach((g) => selectedIds.add(g.id));
      renderGroups();
    });

    document.getElementById("grSelectAllBtn").addEventListener("click", () => {
      if (!groups.length) return;
      const allSelected = selectedIds.size === groups.length;
      selectedIds.clear();
      if (!allSelected) groups.forEach((g) => selectedIds.add(g.id));
      renderGroups();
    });

    document.getElementById("grTaskForm").addEventListener("submit", async (e) => {
      e.preventDefault();
      const alertEl = document.getElementById("grTaskAlert");
      hideAlert(alertEl);
      if (!selectedIds.size) {
        showAlert(alertEl, "Fetch and select at least one group first.", "error");
        return;
      }
      const accountId = Number(document.getElementById("grAccountSelect").value);
      const titles = document.getElementById("grTitlesInput").value.trim();
      const renameDelay = Number(document.getElementById("grRenameDelay").value);
      const unlimited = document.getElementById("grUnlimited").checked;
      const maxRenames = unlimited ? 0 : Number(document.getElementById("grMaxRenames").value);

      const tasksPayload = Array.from(selectedIds)
        .map((id) => groups.find((g) => g.id === id))
        .filter(Boolean)
        .map((g) => ({
          account_id: accountId,
          thread_id: g.id,
          thread_title: g.name,
          titles,
          rename_delay_seconds: renameDelay,
          max_renames: maxRenames,
        }));

      try {
        const res = await api("/api/tasks/rename/multi/start", {
          method: "POST",
          body: JSON.stringify({ account_id: accountId, tasks: tasksPayload }),
        });
        (res.started || []).forEach((t) => {
          const grp = groups.find((g) => g.id === t.thread_id);
          if (grp) grp.rename_task = t;
        });
        renderGroups();
        if (res.errors && res.errors.length) {
          const msg = `Started ${res.started.length} rename task(s); ${res.errors.length} failed (${res.errors[0].error}).`;
          showAlert(alertEl, msg, "info");
          toast(msg, "warning");
        } else {
          showAlert(alertEl, `Started rename task for ${res.started.length} group(s).`, "success");
          toast(`Started ${res.started.length} rename task(s).`, "success");
        }
      } catch (err) {
        const summary =
          err.data && err.data.errors && err.data.errors.length
            ? err.data.errors.map((x) => `${x.thread_id}: ${x.error}`).join(" | ")
            : err.message;
        showAlert(alertEl, summary, "error");
        toast(summary, "error");
      }
    });

    document.getElementById("grStopBtn").addEventListener("click", async () => {
      const accountId = document.getElementById("grAccountSelect").value;
      const targetIds = selectedIds.size
        ? Array.from(selectedIds)
        : groups.filter((g) => g.rename_task && g.rename_task.is_active).map((g) => g.id);
      if (!targetIds.length) {
        toast("No active rename tasks to stop.", "warning");
        return;
      }
      let count = 0;
      for (const id of targetIds) {
        try {
          const res = await api(`/api/tasks/${encodeURIComponent(`${accountId}:${id}:rename`)}/stop`, { method: "POST" });
          const grp = groups.find((g) => g.id === id);
          if (grp) grp.rename_task = res.task;
          count++;
        } catch {
          // ignore groups without an active rename task
        }
      }
      renderGroups();
      toast(`Stop signal sent for ${count} group(s).`, "warning");
    });

    document.getElementById("grRenameNowBtn").addEventListener("click", async () => {
      const alertEl = document.getElementById("grTaskAlert");
      hideAlert(alertEl);
      if (!selectedIds.size) {
        showAlert(alertEl, "Fetch and select at least one group first.", "error");
        return;
      }
      const lines = document.getElementById("grTitlesInput").value
        .split(/\r?\n/)
        .map((l) => l.trim())
        .filter(Boolean);
      if (!lines.length) {
        showAlert(alertEl, "Enter a new group name on the first line.", "error");
        return;
      }
      const newTitle = lines[0];
      const accountId = Number(document.getElementById("grAccountSelect").value);
      const btn = document.getElementById("grRenameNowBtn");
      btn.disabled = true;
      btn.textContent = "Renaming…";
      let okCount = 0;
      const failMsgs = [];
      try {
        for (const id of Array.from(selectedIds)) {
          try {
            const res = await api("/api/groups/rename-now", {
              method: "POST",
              body: JSON.stringify({ account_id: accountId, thread_id: id, new_title: newTitle }),
            });
            const grp = groups.find((g) => g.id === id);
            if (grp) grp.name = res.new_title;
            okCount++;
          } catch (err) {
            failMsgs.push(`${id}: ${err.message}`);
          }
        }
        renderGroups();
        if (failMsgs.length) {
          const msg = `Renamed ${okCount} group(s); ${failMsgs.length} failed (${failMsgs[0]}).`;
          showAlert(alertEl, msg, okCount ? "info" : "error");
          toast(msg, okCount ? "warning" : "error");
        } else {
          showAlert(alertEl, `Renamed ${okCount} group(s) to "${newTitle}".`, "success");
          toast(`Renamed ${okCount} group(s).`, "success");
        }
      } finally {
        btn.disabled = false;
        btn.textContent = "Rename Now (Selected)";
      }
    });
  });
})();
