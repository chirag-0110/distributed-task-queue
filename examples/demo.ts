/**
 * Demo script — populates the task queue with sample jobs
 * Run: npm run demo (while the server is running)
 */

const API = 'http://localhost:3000';

async function addJob(queue: string, name: string, data: Record<string, unknown>, options?: Record<string, unknown>) {
  const res = await fetch(`${API}/api/queues/${queue}/jobs`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ name, data, ...options }),
  });
  const job = await res.json();
  console.log(`  [${queue}] Added job: ${job.id} (${name})`);
  return job;
}

async function main() {
  console.log('🚀 Distributed Task Queue — Demo\n');

  // 1. Email jobs (various priorities)
  console.log('📧 Adding email jobs...');
  const emails = [
    { to: 'alice@example.com', subject: 'Welcome!', template: 'welcome' },
    { to: 'bob@example.com', subject: 'Password Reset', template: 'reset' },
    { to: 'carol@example.com', subject: 'Invoice #1234', template: 'invoice' },
    { to: 'dave@example.com', subject: 'Weekly Digest', template: 'digest' },
    { to: 'eve@example.com', subject: 'Account Alert', template: 'alert' },
  ];

  for (const email of emails) {
    await addJob('email', 'send-email', email, {
      priority: email.template === 'alert' ? 20 : email.template === 'reset' ? 10 : 5,
    });
  }

  // 2. Bulk email jobs
  console.log('\n📧 Adding bulk email jobs...');
  const bulkEmails = Array.from({ length: 20 }, (_, i) => ({
    name: 'send-email',
    data: { to: `user${i + 1}@example.com`, subject: 'Newsletter', template: 'newsletter' },
  }));

  const bulkRes = await fetch(`${API}/api/queues/email/jobs/bulk`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ jobs: bulkEmails }),
  });
  const bulkJobs = await bulkRes.json();
  console.log(`  Added ${bulkJobs.length} bulk email jobs`);

  // 3. Image processing jobs
  console.log('\n🖼️  Adding image processing jobs...');
  const images = [
    { url: 'https://example.com/photo1.jpg', resize: '800x600', format: 'webp' },
    { url: 'https://example.com/photo2.png', resize: '1200x800', format: 'avif' },
    { url: 'https://example.com/banner.jpg', resize: '1920x1080', format: 'webp' },
  ];

  for (const img of images) {
    await addJob('image-processing', 'resize-image', img);
  }

  // 4. Webhook delivery jobs (some will fail to demonstrate retries + DLQ)
  console.log('\n🔗 Adding webhook delivery jobs...');
  const webhooks = Array.from({ length: 15 }, (_, i) => ({
    url: `https://api.merchant${i + 1}.com/webhooks`,
    event: i % 3 === 0 ? 'order.created' : i % 3 === 1 ? 'payment.completed' : 'shipment.updated',
    payload: { orderId: `ORD-${1000 + i}`, timestamp: Date.now() },
  }));

  for (const wh of webhooks) {
    await addJob('webhooks', 'deliver-webhook', wh);
  }

  // 5. Delayed jobs (scheduled for future execution)
  console.log('\n⏰ Adding delayed jobs...');
  await addJob('email', 'send-email', {
    to: 'reminder@example.com',
    subject: 'Reminder: Meeting in 30 seconds',
    template: 'reminder',
  }, { delay: 30000 });

  await addJob('webhooks', 'deliver-webhook', {
    url: 'https://api.scheduled.com/hook',
    event: 'report.generated',
    payload: { reportId: 'RPT-001' },
  }, { delay: 15000 });

  // Summary
  console.log('\n─────────────────────────────────');
  console.log('✅ Demo jobs added successfully!');
  console.log('   Open http://localhost:5173 to see the dashboard');
  console.log('   Or check http://localhost:3000/api/health\n');

  // Live status
  const health = await fetch(`${API}/api/health`).then(r => r.json());
  console.log('📊 Current status:');
  for (const q of health.queues) {
    console.log(`   ${q.name}: waiting=${q.waiting} active=${q.active} completed=${q.completed} failed=${q.failed} dead=${q.dead}`);
  }
}

main().catch(console.error);
