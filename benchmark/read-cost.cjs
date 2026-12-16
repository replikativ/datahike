// Run from the project root after compiling :browser-read-cost.
const karma = require("karma");
const options = {
    files: ["browser-read-cost.js"],
    customLaunchers: {
        ChromeCost: {
            base: "ChromeHeadless",
            flags: ["--enable-precise-memory-info"]
        }
    },
    browsers: ["ChromeCost"],
    colors: false,
    reporters: ["dots"]
};
karma.config.parseConfig(require.resolve("../karma.conf.js"), options,
                         {promiseConfig: true, throwErrors: true})
    .then(config => new karma.Server(config, code => process.exit(code)).start())
    .catch(error => { console.error(error); process.exit(1); });
