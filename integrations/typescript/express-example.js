'use strict';
/** VAZI + Express example — Phase C: TESTED with real Express
 * against a live server (test/integrations.test.js). The app lives in
 * express-app.js. Run: npm install && VAZI_TOKEN=… node express-example.js
 */
const { createApp } = require('./express-app');

if (require.main === module) {
  const port = Number(process.env.PORT || 3000);
  createApp().listen(port, () => console.log(`VAZI express example on :${port}`));
}

module.exports = { createApp };
