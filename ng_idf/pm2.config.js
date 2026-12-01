// PM2 keeps the NG-IDF flow served on chinook04 as the snapdata user (see ng_idf/README.md, "Serve with PM2").
// Paths are worked out from this file's location and $HOME, so it works from any clone of this repo.
//   pm2 start ng_idf/pm2.config.js && pm2 save
const path = require('path');

const repo = path.resolve(__dirname, '..');   // the clone of ua-snap/prefect this file is in

module.exports = {
  apps: [
    {
      name: 'ngidf_pipeline',
      cwd: repo,
      script: path.join(repo, 'ng_idf', 'ngidf_pipeline.py'),
      // conda env with prefect=2.14.13, paramiko, griffe<1.0, pydantic<2.11 (the server runs Prefect 2.14.13)
      interpreter: path.join(process.env.HOME, 'miniconda3', 'envs', 'ngidf_prefect', 'bin', 'python'),
      env: {
        PYTHONPATH: repo,   // the flow imports utils/ from the repo root
        PREFECT_API_URL: 'https://prefect.earthmaps.io/api',
        PYTHONUNBUFFERED: '1',   // log lines reach `pm2 logs` as they are written
      },
      autorestart: true,
    },
  ],
};
