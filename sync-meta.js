const SftpClient = require('ssh2-sftp-client');
const fs = require('fs');
const path = require('path');
const { Readable } = require('stream');
const csv = require('csv-parser');
const crypto = require('crypto');
const axios = require('axios');

// Configuration from Environment Variables
const sftpConfig = {
  host: process.env.SFTP_HOST,
  username: process.env.SFTP_USER,
  password: process.env.SFTP_PASSWORD,
  port: 22
};

const META_ACCESS_TOKEN = process.env.META_ACCESS_TOKEN;
const META_AUDIENCE_ID = process.env.META_AUDIENCE_ID;
const LOCAL_FILE_PATH = path.join(__dirname, 'downloaded_audience.csv');

const BATCH_SIZE = 10000; // Meta's documented max per usersreplace call
const BATCH_DELAY_MS = parseInt(process.env.BATCH_DELAY_MS || '8000', 10);
const MAX_RETRIES = 3;
const TEST_LIMIT = parseInt(process.env.TEST_LIMIT || '0', 10);

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

async function downloadLatestSFTPFile() {
  const sftp = new SftpClient();
  const exportDir = '/Export';

  try {
    console.log(`Connecting to SFTP server: ${sftpConfig.host}...`);
    await sftp.connect(sftpConfig);

    console.log(`Listing files in ${exportDir}...`);
    const fileList = await sftp.list(exportDir);

    const matchingFiles = fileList.filter(file => /^AKC_Sales_180_Days.*\.csv$/i.test(file.name));

    if (matchingFiles.length === 0) {
      throw new Error(`File 'AKC_Sales_180_Days' not found in ${exportDir}.`);
    }

    matchingFiles.sort((a, b) => b.modifyTime - a.modifyTime);
    const latestFile = matchingFiles[0].name;
    const remoteFilePath = `${exportDir}/${latestFile}`;

    console.log(`Latest file identified: ${remoteFilePath}`);
    console.log(`Downloading to ${LOCAL_FILE_PATH}...`);

    await sftp.fastGet(remoteFilePath, LOCAL_FILE_PATH);
    console.log('SFTP download complete.');

    await sftp.end();
    return LOCAL_FILE_PATH;
  } catch (err) {
    await sftp.end();
    throw new Error(`SFTP Download failed: ${err.message}`);
  }
}

/**
 * Detects the file's text encoding from its byte-order-mark and decodes it
 * to a clean JS string. Your export file came through as UTF-16LE (BOM FF FE),
 * which is why raw emails were coming out full of null bytes.
 */
function decodeFileBuffer(buffer) {
  if (buffer.length >= 2 && buffer[0] === 0xFF && buffer[1] === 0xFE) {
    console.log('Detected UTF-16LE encoding (BOM FF FE).');
    return buffer.slice(2).toString('utf16le');
  }
  if (buffer.length >= 2 && buffer[0] === 0xFE && buffer[1] === 0xFF) {
    console.log('Detected UTF-16BE encoding (BOM FE FF).');
    const swapped = Buffer.from(buffer.slice(2));
    swapped.swap16();
    return swapped.toString('utf16le');
  }
  if (buffer.length >= 3 && buffer[0] === 0xEF && buffer[1] === 0xBB && buffer[2] === 0xBF) {
    console.log('Detected UTF-8 encoding (BOM EF BB BF).');
    return buffer.slice(3).toString('utf8');
  }
  console.log('No BOM detected, assuming UTF-8.');
  return buffer.toString('utf8');
}

/**
 * Decodes the file with the correct encoding, then parses and SHA-256
 * hashes each valid-looking email. Logs headers/sample row once for visibility.
 */
function parseAndHashCSV(filePath) {
  return new Promise((resolve, reject) => {
    const hashedEmails = [];
    let totalRows = 0;
    let skippedRows = 0;
    let headerLogged = false;

    let fileBuffer;
    try {
      fileBuffer = fs.readFileSync(filePath);
    } catch (err) {
      return reject(new Error(`Failed to read downloaded file: ${err.message}`));
    }

    const csvText = decodeFileBuffer(fileBuffer).replace(/^\uFEFF/, '');

    Readable.from([csvText])
      .pipe(csv())
      .on('data', (row) => {
        totalRows++;

        if (!headerLogged) {
          console.log('CSV columns found:', Object.keys(row));
          console.log('Sample row:', JSON.stringify(row));
          headerLogged = true;
        }

        const rawEmail = row.Email || row.email || row.EMAIL || Object.values(row)[0];

        if (rawEmail && typeof rawEmail === 'string') {
          const cleanEmail = rawEmail.trim().toLowerCase();
          if (cleanEmail.includes('@') && cleanEmail.includes('.')) {
            const hashedEmail = crypto.createHash('sha256').update(cleanEmail).digest('hex');
            hashedEmails.push([hashedEmail]);
          } else {
            skippedRows++;
          }
        } else {
          skippedRows++;
        }
      })
      .on('end', () => {
        console.log(`Parsed ${totalRows} rows, skipped ${skippedRows} invalid, hashed ${hashedEmails.length} valid emails.`);
        resolve(hashedEmails);
      })
      .on('error', (err) => {
        reject(new Error(`CSV Parsing failed: ${err.message}`));
      });
  });
}

async function sendBatchWithRetry(url, form, batchLabel) {
  let lastErr;
  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    try {
      const response = await axios.post(url, form.toString(), {
        headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
        timeout: 120000,
        maxBodyLength: Infinity,
        maxContentLength: Infinity
      });
      console.log(`${batchLabel} result:`, JSON.stringify(response.data));
      return response.data;
    } catch (err) {
      lastErr = err;
      const metaError = err.response ? JSON.stringify(err.response.data, null, 2) : err.message;
      console.error(`${batchLabel} attempt ${attempt}/${MAX_RETRIES} failed:`, metaError);
      if (attempt < MAX_RETRIES) {
        const backoff = 5000 * attempt;
        console.log(`Retrying ${batchLabel} in ${backoff / 1000}s...`);
        await sleep(backoff);
      }
    }
  }
  throw new Error(`${batchLabel} failed after ${MAX_RETRIES} attempts: ${lastErr.message}`);
}

async function uploadToMeta(allEmails) {
  const hashedEmails = TEST_LIMIT > 0 ? allEmails.slice(0, TEST_LIMIT) : allEmails;

  if (hashedEmails.length === 0) {
    console.log('No valid email records to upload. Skipping Meta API call.');
    return;
  }

  const url = `https://graph.facebook.com/v19.0/${META_AUDIENCE_ID}/usersreplace`;
  const sessionId = Math.floor(100000 + Math.random() * 90000000);
  const totalBatches = Math.ceil(hashedEmails.length / BATCH_SIZE);

  console.log(`Uploading ${hashedEmails.length} records in ${totalBatches} batch(es) of up to ${BATCH_SIZE}, ${BATCH_DELAY_MS / 1000}s apart (Replace Session ID: ${sessionId})${TEST_LIMIT > 0 ? ' [TEST MODE]' : ''}...`);

  const startTime = Date.now();

  for (let i = 0; i < totalBatches; i++) {
    const batch = hashedEmails.slice(i * BATCH_SIZE, (i + 1) * BATCH_SIZE);
    const batchLabel = `Batch ${i + 1}/${totalBatches}`;

    const form = new URLSearchParams();
    form.append('access_token', META_ACCESS_TOKEN);
    form.append('payload', JSON.stringify({
      schema: ['EMAIL_SHA256'],
      data: batch
    }));
    form.append('session', JSON.stringify({
      session_id: sessionId,
      batch_seq: i + 1,
      last_batch_flag: i === totalBatches - 1,
      estimated_num_total: hashedEmails.length
    }));

    console.log(`${batchLabel} (${batch.length} records) sending...`);
    await sendBatchWithRetry(url, form, batchLabel);

    if (i < totalBatches - 1) {
      console.log(`Waiting ${BATCH_DELAY_MS / 1000}s before next batch...`);
      await sleep(BATCH_DELAY_MS);
    }
  }

  const elapsedSec = Math.round((Date.now() - startTime) / 1000);
  console.log(`Meta API Sync Success. Total time: ${Math.floor(elapsedSec / 60)}m ${elapsedSec % 60}s.`);
}

async function runPipeline() {
  try {
    const downloadedFile = await downloadLatestSFTPFile();
    const hashedEmails = await parseAndHashCSV(downloadedFile);
    await uploadToMeta(hashedEmails);

    if (fs.existsSync(downloadedFile)) {
      fs.unlinkSync(downloadedFile);
    }

    console.log('Pipeline executed successfully.');
  } catch (err) {
    console.error('Pipeline failed:', err);
    process.exit(1);
  }
}

runPipeline();
