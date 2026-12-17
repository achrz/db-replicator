const fs = require('fs');
const path = require('path');

const STALE_MS = 10 * 60 * 1000; // Kalau lock lebih tua dari ini, anggap proses sebelumnya crash/ngambek, lock diambil alih

function lockFilePath(owner) {
    return path.join(__dirname, `.sync-${owner}.lock`);
}

function acquireLock(owner) {
    const LOCK_FILE = lockFilePath(owner);
    if (fs.existsSync(LOCK_FILE)) {
        const info = JSON.parse(fs.readFileSync(LOCK_FILE, 'utf8'));
        if (Date.now() - info.time < STALE_MS) {
            console.log(`🔒 [${owner}] Lock sedang dipegang oleh '${info.owner}' (mulai ${new Date(info.time).toLocaleString()}). Skip run ini biar gak rebutan row-lock di DB.`);
            return false;
        }
        console.log(`⚠️  [${owner}] Lock basi ditemukan (dari '${info.owner}', pid ${info.pid}). Diambil alih.`);
    }
    fs.writeFileSync(LOCK_FILE, JSON.stringify({ owner, time: Date.now(), pid: process.pid }));
    return true;
}

function releaseLock(owner) {
    try { fs.unlinkSync(lockFilePath(owner)); } catch (e) { /* udah gak ada / bukan masalah */ }
}

module.exports = { acquireLock, releaseLock };
