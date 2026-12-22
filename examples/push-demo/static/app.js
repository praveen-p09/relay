const status = document.getElementById("status");

const api = async (path, body) => {
  const res = await fetch(path, {
    method: body === undefined ? "GET" : "POST",
    headers: { "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const data = await res.json();
  if (!res.ok) throw new Error(JSON.stringify(data.detail));
  return data;
};

const decodeKey = (text) =>
  Uint8Array.from(atob(text.replace(/-/g, "+").replace(/_/g, "/")), (c) => c.charCodeAt(0));

const enable = async () => {
  if (!("serviceWorker" in navigator) || !("PushManager" in window)) {
    return "This browser cannot receive push here.";
  }
  if ((await Notification.requestPermission()) !== "granted") {
    return "Notifications are blocked for this site.";
  }
  await navigator.serviceWorker.register("sw.js");
  const registration = await navigator.serviceWorker.ready;
  const { public_key } = await api("/api/public-key");
  const subscription = await registration.pushManager.subscribe({
    userVisibleOnly: true,
    applicationServerKey: decodeKey(public_key),
  });
  await api("/api/subscribe", subscription);
  return "This device is registered.";
};

const notify = async () => {
  const { id } = await api("/api/notify", {});
  for (let i = 0; i < 20; i++) {
    const n = await api(`/api/status/${id}`);
    if (n.status !== "queued" && n.status !== "sending") {
      return `Status: ${n.status}${n.error_code ? ` (${n.error_code})` : ""}`;
    }
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
  return "Still in the queue. Are the workers running?";
};

for (const [id, action] of Object.entries({ enable, notify })) {
  document.getElementById(id).onclick = async () => {
    status.textContent = "Working…";
    status.textContent = await action().catch((error) => `Error: ${error.message}`);
  };
}
