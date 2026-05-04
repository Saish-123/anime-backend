// ecosystem.config.js — PM2 production config
// Start with: pm2 start ecosystem.config.js
// Monitor:    pm2 monit
// Logs:       pm2 logs
// Restart:    pm2 restart all
 
module.exports = {
  apps: [
    {
      name: "animeiq-api",
      script: "server.js",
 
      // Let server.js handle clustering internally
      instances: 1,
      exec_mode: "fork",
 
      // Auto-restart if memory exceeds 512MB
      max_memory_restart: "512M",
 
      // Watch for file changes (disable in production)
      watch: false,
 
      // Environment variables
      env: {
        NODE_ENV: "development",
        PORT: 3000,
      },
      env_production: {
        NODE_ENV: "production",
        PORT: 3000,
      },
 
      // Logging
      out_file: "./logs/out.log",
      error_file: "./logs/error.log",
      merge_logs: true,
      log_date_format: "YYYY-MM-DD HH:mm:ss",
 
      // Crash recovery
      restart_delay: 1000,
      max_restarts: 10,
      min_uptime: "5s",
 
      // Graceful shutdown
      kill_timeout: 10000,
      listen_timeout: 8000,
 
      // Node.js performance flags
      node_args: "--max-old-space-size=512 --optimize-for-size",
    },
  ],
};