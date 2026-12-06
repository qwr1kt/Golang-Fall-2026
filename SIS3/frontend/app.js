const API_BASE = window.API_BASE || "http://localhost:8080";

const form = document.getElementById("form");
const text = document.getElementById("text");
const submit = document.getElementById("submit");
const status = document.getElementById("status");
const tasks = document.getElementById("tasks");

function setStatus(msg, kind) {
  status.textContent = msg;
  status.className = kind || "";
}

form.addEventListener("submit", async (e) => {
  e.preventDefault();
  submit.disabled = true;
  setStatus("Sending…");
  try {
    const res = await fetch(API_BASE + "/tasks", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ text: text.value })
    });
    const data = await res.json();
    if (res.status === 202) {
      setStatus("Accepted: task #" + data.id + " (" + data.status + ")", "ok");
      text.value = "";
    } else {
      setStatus(res.status + ": " + (data.error || JSON.stringify(data)), "err");
    }
    await loadTasks();
  } catch (err) {
    setStatus("Network error: " + err.message, "err");
  } finally {
    submit.disabled = false;
  }
});

function badge(s) {
  const name = s || "";
  return '<span class="badge ' + name + '">' + name + "</span>";
}

function esc(v) {
  return String(v).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}

function cell(v) {
  return v === undefined || v === null || v === "" ? "—" : v;
}

async function loadTasks() {
  try {
    const res = await fetch(API_BASE + "/tasks");
    if (!res.ok) throw new Error(res.status + " " + res.statusText);
    const list = await res.json();
    if (!list || list.length === 0) {
      tasks.innerHTML = '<tr><td class="empty" colspan="8">No tasks yet</td></tr>';
      return;
    }
    tasks.innerHTML = list.map((t) => {
      const r = t.result || {};
      return "<tr>" +
        "<td><code>" + t.id + "</code></td>" +
        '<td class="txt">' + (t.text ? esc(t.text) : "—") + "</td>" +
        "<td>" + badge(t.status) + "</td>" +
        "<td>" + cell(t.worker) + "</td>" +
        "<td>" + cell(r.words) + "</td>" +
        "<td>" + cell(r.characters) + "</td>" +
        "<td>" + cell(r.lines) + "</td>" +
        "<td>" + (t.error ? esc(t.error) : "—") + "</td>" +
        "</tr>";
    }).join("");
  } catch (err) {
    tasks.innerHTML = '<tr><td class="empty" colspan="8">Could not load tasks: ' +
      err.message + "</td></tr>";
  }
}

loadTasks();
setInterval(loadTasks, 1000);
