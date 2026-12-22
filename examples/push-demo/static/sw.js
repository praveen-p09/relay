self.addEventListener("push", (event) => {
  const { id, title, body } = event.data.json();
  // Same tag = same notification: if Relay ever delivers twice, the second replaces the first.
  event.waitUntil(self.registration.showNotification(title || "Notification", { body, tag: id }));
});

self.addEventListener("notificationclick", (event) => {
  event.notification.close();
  event.waitUntil(self.clients.openWindow("/"));
});
