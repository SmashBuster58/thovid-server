const express = require("express");
const cors = require("cors");
const multer = require("multer");
const fs = require("fs");
const path = require("path");
const os = require("os");
const crypto = require("crypto");
const { spawn } = require("child_process");
const { pipeline } = require("stream");
const { promisify } = require("util");
const pipelineAsync = promisify(pipeline);
const ffmpegPath = require("ffmpeg-static");
const { google } = require("googleapis");
const { authenticate } = require("@google-cloud/local-auth");

const app = express();
const PORT = process.env.PORT || 3000;
const ROOT = __dirname;
const UPLOAD_DIR = path.join(ROOT, "upload");
const CREDENTIALS_PATH = path.join(ROOT, "credentials.json");
const TOKEN_PATH = path.join(ROOT, "token.json");
const SCOPES = ["https://www.googleapis.com/auth/drive.file"];

const MAX_UPLOAD_BYTES = 1024 * 1024 * 1024;
const MEMORY_CONVERSION_LIMIT = 0.70;
const FFMPEG_TIMEOUT_MS = 15 * 60 * 1000;

let drive = null;
let activeUploads = 0;
let activeConversions = 0;

fs.mkdirSync(UPLOAD_DIR, { recursive: true });

app.use(cors({
  origin: true,
  methods: ["GET", "POST", "DELETE", "OPTIONS"],
  allowedHeaders: ["Content-Type", "Range", "Authorization"],
  exposedHeaders: [
    "Content-Length",
    "Content-Range",
    "Accept-Ranges",
    "Content-Type"
  ]
}));

app.use(express.json({ limit: "1mb" }));

const storage = multer.diskStorage({
  destination: (req, file, cb) => cb(null, UPLOAD_DIR),
  filename: (req, file, cb) => {
    const ext = path.extname(file.originalname);
    const name = path.basename(file.originalname, ext)
      .replace(/[^\w\- ]/g, "")
      .replace(/\s+/g, "-")
      .slice(0, 100) || "file";

    cb(null, `${Date.now()}-${crypto.randomBytes(4).toString("hex")}-${name}${ext}`);
  }
});

const upload = multer({
  storage,
  limits: {
    fileSize: MAX_UPLOAD_BYTES,
    files: 2,
    fields: 10,
    parts: 12
  }
});

function cleanup(file) {
  try {
    if (file && fs.existsSync(file)) fs.unlinkSync(file);
  } catch (e) {
    console.error("Cleanup error:", e.message);
  }
}

function statusOf(error) {
  return error?.code || error?.response?.status || 0;
}

function validFileId(id) {
  return /^[a-zA-Z0-9_-]+$/.test(String(id || ""));
}

function uploadGate(req, res, next) {
  if (activeUploads >= 1) {
    return res.status(429).json({
      success: false,
      error: "The upload server is busy. Please try again shortly."
    });
  }

  activeUploads++;
  let released = false;

  const release = () => {
    if (released) return;
    released = true;
    activeUploads = Math.max(0, activeUploads - 1);
  };

  res.once("finish", release);
  res.once("close", release);
  req.once("aborted", release);

  next();
}

function getMemoryStats() {
  let limit = 0;
  let used = 0;

  try {
    const max = fs.readFileSync(
      "/sys/fs/cgroup/memory.max", "utf8"
    ).trim();

    const current = fs.readFileSync(
      "/sys/fs/cgroup/memory.current", "utf8"
    ).trim();

    if (max !== "max") {
      limit = Number(max);
      used = Number(current);
    }
  } catch {}

  if (!(limit > 0)) {
    try {
      limit = Number(fs.readFileSync(
        "/sys/fs/cgroup/memory/memory.limit_in_bytes", "utf8"
      ).trim());

      used = Number(fs.readFileSync(
        "/sys/fs/cgroup/memory/memory.usage_in_bytes", "utf8"
      ).trim());

      if (limit > os.totalmem() * 4) limit = 0;
    } catch {}
  }

  if (!(limit > 0)) {
    limit = os.totalmem();
    used = process.memoryUsage().rss;
  }

  return {
    limit,
    used,
    percent: limit > 0 ? used / limit : 1
  };
}

function enoughDisk(requiredBytes) {
  try {
    const stat = fs.statfsSync(UPLOAD_DIR);
    return stat.bavail * stat.bsize >= requiredBytes;
  } catch {
    return false;
  }
}

async function convertTo240p(inputPath, inputSize) {
  if (!ffmpegPath) {
    throw new Error("FFmpeg is missing. Install ffmpeg-static and redeploy.");
  }

  if (activeConversions > 0) {
    throw new Error("Another conversion is already running.");
  }

  const memory = getMemoryStats();

  if (memory.percent >= MEMORY_CONVERSION_LIMIT) {
    throw new Error(
      `Conversion skipped to protect RAM (${Math.round(memory.percent * 100)}% used).`
    );
  }

  const required = Math.max(
    150 * 1024 * 1024,
    Math.ceil(Number(inputSize || 0) * 0.25)
  );

  if (!enoughDisk(required)) {
    throw new Error("Insufficient temporary disk space for conversion.");
  }

  const outputPath = path.join(
    UPLOAD_DIR,
    `240p-${crypto.randomBytes(10).toString("hex")}.mp4`
  );

  activeConversions++;

  try {
    await new Promise((resolve, reject) => {
      const args = [
        "-hide_banner", "-loglevel", "error", "-nostdin", "-y",
        "-threads", "1", "-filter_threads", "1",
        "-i", inputPath,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-vf",
        "scale=w='min(426,iw)':h='min(240,ih)':force_original_aspect_ratio=decrease:force_divisible_by=2",
        "-r", "24",
        "-c:v", "libx264", "-preset", "ultrafast", "-crf", "32",
        "-pix_fmt", "yuv420p", "-threads", "1",
        "-c:a", "aac", "-b:a", "64k", "-ac", "2",
        "-movflags", "+faststart",
        "-f", "mp4", outputPath
      ];

      let stderr = "";
      let settled = false;
      let timer;

      const finish = error => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        error ? reject(error) : resolve();
      };

      const child = spawn(ffmpegPath, args, {
        stdio: ["ignore", "ignore", "pipe"]
      });

      timer = setTimeout(() => {
        child.kill("SIGKILL");
        finish(new Error("FFmpeg conversion timed out."));
      }, FFMPEG_TIMEOUT_MS);

      child.stderr.on("data", chunk => {
        stderr = (stderr + chunk.toString()).slice(-3000);
      });

      child.once("error", finish);

      child.once("close", code => {
        if (code !== 0) {
          return finish(new Error(
            `FFmpeg exited with code ${code}: ${stderr}`
          ));
        }

        try {
          const stat = fs.statSync(outputPath);

          if (!stat.isFile() || stat.size < 1) {
            return finish(new Error("FFmpeg created an empty file."));
          }

          finish();
        } catch (error) {
          finish(error);
        }
      });
    });

    return outputPath;
  } catch (error) {
    cleanup(outputPath);
    throw error;
  } finally {
    activeConversions = Math.max(0, activeConversions - 1);
  }
}

async function getAuth() {
  if (!fs.existsSync(CREDENTIALS_PATH)) {
    throw new Error("credentials.json not found.");
  }

  const credentials = JSON.parse(
    fs.readFileSync(CREDENTIALS_PATH, "utf8")
  );

  const installed = credentials.installed || credentials.web;

  if (!installed) {
    throw new Error(
      "credentials.json does not contain installed or web OAuth credentials."
    );
  }

  if (fs.existsSync(TOKEN_PATH)) {
    try {
      const saved = JSON.parse(
        fs.readFileSync(TOKEN_PATH, "utf8")
      );

      const token = saved.credentials || saved.tokens || saved;

      if (token && token.access_token) {
        const auth = new google.auth.OAuth2(
          installed.client_id,
          installed.client_secret,
          installed.redirect_uris?.[0] || "http://localhost"
        );

        auth.setCredentials(token);

        if (token.refresh_token) {
          auth.on("tokens", tokens => {
            const updated = { ...token, ...tokens };

            try {
              fs.writeFileSync(
                TOKEN_PATH,
                JSON.stringify({ credentials: updated }, null, 2)
              );
            } catch (error) {
              console.log("Token refresh save skipped:", error.message);
            }
          });
        }

        return auth;
      }
    } catch (error) {
      console.log("Saved token could not be used:", error.message);
    }
  }

  if (process.env.RENDER) {
    throw new Error(
      "token.json is missing or invalid. Add token.json as a Render Secret File."
    );
  }

  console.log("Opening Google authorization...");

  const auth = await authenticate({
    keyfilePath: CREDENTIALS_PATH,
    scopes: SCOPES
  });

  if (!auth.credentials?.access_token) {
    throw new Error("Google OAuth did not return an access token.");
  }

  try {
    fs.writeFileSync(
      TOKEN_PATH,
      JSON.stringify({ credentials: auth.credentials }, null, 2)
    );
  } catch (error) {
    console.log("Could not save token:", error.message);
  }

  return auth;
}

async function getDrive() {
  if (drive) return drive;

  const auth = await getAuth();

  drive = google.drive({
    version: "v3",
    auth
  });

  return drive;
}

async function getUploadFolder() {
  const d = await getDrive();

  const result = await d.files.list({
    q: "name='ThoVid Uploads' and mimeType='application/vnd.google-apps.folder' and trashed=false",
    spaces: "drive",
    fields: "files(id,name)",
    pageSize: 10
  });

  if (result.data.files?.length) {
    return result.data.files[0].id;
  }

  const folder = await d.files.create({
    requestBody: {
      name: "ThoVid Uploads",
      mimeType: "application/vnd.google-apps.folder"
    },
    fields: "id,name"
  });

  return folder.data.id;
}

async function createVideoFolder(videoName) {
  const d = await getDrive();
  const parentFolderId = await getUploadFolder();

  const folder = await d.files.create({
    requestBody: {
      name: videoName,
      mimeType: "application/vnd.google-apps.folder",
      parents: [parentFolderId]
    },
    fields: "id,name"
  });

  return folder.data.id;
}

async function makePublic(fileId) {
  const d = await getDrive();

  try {
    await d.permissions.create({
      fileId,
      requestBody: {
        type: "anyone",
        role: "reader"
      },
      fields: "id"
    });
  } catch (error) {
    console.error("Could not make Drive file public:", error.message);
  }
}

app.get("/", (req, res) => {
  res.send("ThoVid upload server is running.");
});

app.get("/health", (req, res) => {
  const memory = getMemoryStats();

  res.json({
    ok: true,
    service: "ThoVid Google Drive Upload Server",
    uptimeSeconds: Math.round(process.uptime()),
    memory: {
      usedBytes: memory.used,
      limitBytes: memory.limit,
      usedPercent: Math.round(memory.percent * 100)
    },
    activeUploads,
    activeConversions,
    ffmpegAvailable: !!ffmpegPath
  });
});

app.get("/auth/status", async (req, res) => {
  try {
    const auth = await getAuth();

    res.json({
      authenticated: !!auth.credentials?.access_token,
      hasRefreshToken: !!auth.credentials?.refresh_token
    });
  } catch (error) {
    console.error("AUTH STATUS ERROR:", error.message);

    res.status(500).json({
      authenticated: false,
      error: error.message
    });
  }
});

app.post(
  "/upload",
  uploadGate,
  upload.fields([
    { name: "video", maxCount: 1 },
    { name: "thumbnail", maxCount: 1 }
  ]),
  async (req, res) => {
    let localVideo = null;
    let localThumbnail = null;
    let localLowQuality = null;
    let createdVideoId = null;
    let createdThumbnailId = null;
    let lowQualityFileId = null;

    try {
      const videoFile = req.files?.video?.[0];
      const thumbnailFile = req.files?.thumbnail?.[0];

      if (!videoFile) {
        return res.status(400).json({
          success: false,
          error: "No video file was uploaded."
        });
      }

      localVideo = videoFile.path;
      localThumbnail = thumbnailFile?.path || null;

      const d = await getDrive();
      const videoName = req.body.name || videoFile.originalname;
      const folderId = await createVideoFolder(videoName);

      const videoResult = await d.files.create({
        requestBody: {
          name: videoName,
          parents: [folderId],
          description: "ThoVid video"
        },
        media: {
          mimeType: videoFile.mimetype || "application/octet-stream",
          body: fs.createReadStream(localVideo)
        },
        fields: "id,name,mimeType,size"
      });

      const fileId = videoResult.data.id;
      createdVideoId = fileId;

      if (!fileId) {
        throw new Error("Google Drive did not return a video file ID.");
      }

      await makePublic(fileId);

      try {
        console.log("Checking whether 240p conversion is safe...");

        localLowQuality = await convertTo240p(
          localVideo,
          videoFile.size
        );

        const lowResult = await d.files.create({
          requestBody: {
            name: `${path.parse(videoName).name}-240p.mp4`,
            parents: [folderId],
            description: "ThoVid 240p playback copy",
            appProperties: {
              thovidOriginalFileId: fileId,
              thovidQuality: "240p"
            }
          },
          media: {
            mimeType: "video/mp4",
            body: fs.createReadStream(localLowQuality)
          },
          fields: "id,name,mimeType,size"
        });

        lowQualityFileId = lowResult.data.id;

        if (!lowQualityFileId) {
          throw new Error("Google Drive did not return the 240p file ID.");
        }

        await makePublic(lowQualityFileId);

        await d.files.update({
          fileId,
          requestBody: {
            appProperties: { thovid240pId: lowQualityFileId }
          },
          fields: "id,appProperties"
        });

        console.log("240p playback copy created:", lowQualityFileId);
      } catch (conversionError) {
        console.error(
          "240p conversion skipped/failed; original is preserved:",
          conversionError.message
        );

        if (lowQualityFileId) {
          try {
            await d.files.delete({ fileId: lowQualityFileId });
          } catch (deleteError) {
            console.error(
              "Could not delete failed 240p copy:",
              deleteError.message
            );
          }

          lowQualityFileId = null;
        }
      } finally {
        cleanup(localLowQuality);
        localLowQuality = null;
      }

      let thumbnailFileId = null;
      let thumbnailDriveUrl = null;
      let thumbnailPreviewUrl = null;

      if (thumbnailFile) {
        const thumbnailResult = await d.files.create({
          requestBody: {
            name: req.body.thumbnailName || thumbnailFile.originalname,
            parents: [folderId],
            description: "ThoVid video thumbnail"
          },
          media: {
            mimeType: thumbnailFile.mimetype || "image/jpeg",
            body: fs.createReadStream(localThumbnail)
          },
          fields: "id,name,mimeType,size"
        });

        thumbnailFileId = thumbnailResult.data.id;
        createdThumbnailId = thumbnailFileId;

        if (!thumbnailFileId) {
          throw new Error("Google Drive did not return a thumbnail file ID.");
        }

        await makePublic(thumbnailFileId);

        thumbnailDriveUrl =
          `https://drive.google.com/file/d/${thumbnailFileId}/view`;
      }

      cleanup(localVideo);
      localVideo = null;

      cleanup(localThumbnail);
      localThumbnail = null;

      const protocol = String(
        req.headers["x-forwarded-proto"] || req.protocol
      ).split(",")[0].trim();

      const baseUrl = `${protocol}://${req.get("host")}`;

      if (thumbnailFileId) {
        thumbnailPreviewUrl =
          `${baseUrl}/thumbnail/${encodeURIComponent(thumbnailFileId)}`;
      }

      res.json({
        success: true,
        fileId,
        name: videoResult.data.name,
        mimeType: videoResult.data.mimeType,
        size: videoResult.data.size || videoFile.size,
        driveUrl: `https://drive.google.com/file/d/${fileId}/view`,
        previewUrl: `https://drive.google.com/file/d/${fileId}/preview`,
        streamUrl: `${baseUrl}/stream/${fileId}`,
        playbackQuality: lowQualityFileId ? "240p" : "original",
        lowQualityFileId,
        thumbnailFileId,
        thumbnailDriveUrl,
        thumbnailPreviewUrl
      });

      console.log("Upload complete:", fileId);
    } catch (error) {
      console.error("UPLOAD ERROR:", error);

      cleanup(localVideo);
      cleanup(localThumbnail);
      cleanup(localLowQuality);

      const d = drive;

      if (d) {
        for (const id of [
          createdThumbnailId,
          lowQualityFileId,
          createdVideoId
        ]) {
          if (!id) continue;

          try {
            await d.files.delete({ fileId: id });
          } catch (cleanupError) {
            console.error(
              "Drive rollback cleanup failed:",
              cleanupError.message
            );
          }
        }
      }

      if (!res.headersSent && !res.destroyed) {
        res.status(500).json({
          success: false,
          error: error.message || "Upload failed."
        });
      }
    }
  }
);

app.delete("/delete/:fileId", async (req, res) => {
  try {
    const fileId = String(req.params.fileId || "").trim();
    const thumbnailFileId = String(
      req.query.thumbnailFileId || ""
    ).trim();

    if (!validFileId(fileId)) {
      return res.status(400).json({
        success: false,
        error: "Invalid Google Drive video file ID."
      });
    }

    if (thumbnailFileId && !validFileId(thumbnailFileId)) {
      return res.status(400).json({
        success: false,
        error: "Invalid Google Drive thumbnail file ID."
      });
    }

    const d = await getDrive();
    let parentFolderId = null;
    let linkedLowQualityId = null;
    let videoDeleted = false;
    let thumbnailDeleted = false;
    let thumbnailAlreadyDeleted = false;
    let folderDeleted = false;

    try {
      const meta = await d.files.get({
        fileId,
        fields: "id,name,parents,appProperties"
      });

      parentFolderId = meta.data.parents?.[0] || null;
      linkedLowQualityId = meta.data.appProperties?.thovid240pId || null;
    } catch (error) {
      if (statusOf(error) !== 404) throw error;
    }

    if (linkedLowQualityId && validFileId(linkedLowQualityId)) {
      try {
        await d.files.delete({ fileId: linkedLowQualityId });
        console.log("Deleted 240p playback copy:", linkedLowQualityId);
      } catch (error) {
        if (statusOf(error) !== 404) {
          console.error("Could not delete 240p copy:", error.message);
        }
      }
    }

    try {
      await d.files.delete({ fileId });
      videoDeleted = true;
    } catch (error) {
      if (statusOf(error) === 404) {
        videoDeleted = true;
      } else if (statusOf(error) === 403) {
        return res.status(403).json({
          success: false,
          error: "Google Drive denied permission to delete this video."
        });
      } else {
        throw error;
      }
    }

    if (thumbnailFileId) {
      try {
        await d.files.delete({ fileId: thumbnailFileId });
        thumbnailDeleted = true;
      } catch (error) {
        if (statusOf(error) === 404) {
          thumbnailDeleted = true;
          thumbnailAlreadyDeleted = true;
        } else if (statusOf(error) === 403) {
          return res.status(403).json({
            success: false,
            videoDeleted,
            thumbnailDeleted: false,
            error: "Video deleted, but Google Drive denied thumbnail deletion."
          });
        } else {
          throw error;
        }
      }
    }

    if (parentFolderId) {
      try {
        const children = await d.files.list({
          q: `'${parentFolderId}' in parents and trashed=false`,
          spaces: "drive",
          fields: "files(id,name)",
          pageSize: 100
        });

        if ((children.data.files || []).length === 0) {
          await d.files.delete({ fileId: parentFolderId });
          folderDeleted = true;
        }
      } catch (error) {
        if (statusOf(error) !== 404) {
          console.error("Folder cleanup error:", error.message);
        }
      }
    }

    res.json({
      success: true,
      deleted: true,
      videoDeleted,
      thumbnailDeleted: thumbnailFileId ? thumbnailDeleted : false,
      thumbnailAlreadyDeleted,
      folderDeleted,
      fileId,
      thumbnailFileId: thumbnailFileId || null
    });
  } catch (error) {
    console.error("DRIVE DELETE ERROR:", error);

    res.status(500).json({
      success: false,
      error: error.message || "Could not delete Google Drive files."
    });
  }
});

app.get("/thumbnail/:fileId", async (req, res) => {
  try {
    const fileId = String(req.params.fileId || "").trim();

    if (!validFileId(fileId)) {
      return res.status(400).send("Invalid thumbnail file ID.");
    }

    const d = await getDrive();

    const meta = await d.files.get({
      fileId,
      fields: "id,name,mimeType,size"
    });

    const response = await d.files.get(
      { fileId, alt: "media" },
      { responseType: "stream" }
    );

    res.status(200).set({
      "Content-Type": meta.data.mimeType || "image/jpeg",
      "Cache-Control": "public, max-age=3600"
    });

    await pipelineAsync(response.data, res);
  } catch (error) {
    console.error("THUMBNAIL ERROR:", error.message);

    if (!res.headersSent && !res.destroyed) {
      res.status(statusOf(error) === 404 ? 404 : 502)
        .send("Could not load thumbnail.");
    } else if (!res.destroyed) {
      res.destroy();
    }
  }
});

app.get("/stream/:fileId", async (req, res) => {
  let upstream = null;

  try {
    const fileId = String(req.params.fileId || "").trim();

    if (!validFileId(fileId)) {
      return res.status(400).send("Invalid file ID.");
    }

    const d = await getDrive();

    let meta = await d.files.get({
      fileId,
      fields: "id,name,mimeType,size,appProperties"
    });

    let playbackFileId = meta.data.appProperties?.thovid240pId || fileId;

    if (playbackFileId !== fileId) {
      try {
        meta = await d.files.get({
          fileId: playbackFileId,
          fields: "id,name,mimeType,size"
        });
      } catch (error) {
        console.error("240p copy unavailable; using original:", error.message);
        playbackFileId = fileId;

        meta = await d.files.get({
          fileId,
          fields: "id,name,mimeType,size"
        });
      }
    }

    const size = Number(meta.data.size || 0);

    if (!Number.isSafeInteger(size) || size <= 0) {
      return res.status(404).send("Video size is unavailable.");
    }

    const mimeType = meta.data.mimeType || "video/mp4";
    const rangeHeader = req.headers.range;

    let start = 0;
    let end = size - 1;
    let status = 200;

    if (rangeHeader) {
      const match = /^bytes=(\d*)-(\d*)$/.exec(
        String(rangeHeader).trim()
      );

      if (!match || String(rangeHeader).includes(",")) {
        return res.status(416)
          .set("Content-Range", `bytes */${size}`)
          .end();
      }

      if (match[1] === "" && match[2] === "") {
        return res.status(416)
          .set("Content-Range", `bytes */${size}`)
          .end();
      }

      if (match[1] === "") {
        const suffix = Number(match[2]);

        if (!Number.isSafeInteger(suffix) || suffix <= 0) {
          return res.status(416)
            .set("Content-Range", `bytes */${size}`)
            .end();
        }

        start = Math.max(0, size - suffix);
      } else {
        start = Number(match[1]);
        end = match[2] === "" ? size - 1 : Number(match[2]);
      }

      if (
        !Number.isSafeInteger(start) ||
        !Number.isSafeInteger(end) ||
        start < 0 ||
        start >= size ||
        end < start
      ) {
        return res.status(416)
          .set("Content-Range", `bytes */${size}`)
          .end();
      }

      end = Math.min(end, size - 1);
      status = 206;
    }

    const headers = {
      "Content-Type": mimeType,
      "Content-Length": String(end - start + 1),
      "Accept-Ranges": "bytes",
      "Cache-Control": "public, max-age=3600",
      "X-Content-Type-Options": "nosniff"
    };

    if (status === 206) {
      headers["Content-Range"] = `bytes ${start}-${end}/${size}`;
    }

    const responseOptions = { responseType: "stream" };

    if (rangeHeader) {
      responseOptions.headers = {
        Range: `bytes=${start}-${end}`
      };
    }

    const driveResponse = await d.files.get(
      { fileId: playbackFileId, alt: "media" },
      responseOptions
    );

    upstream = driveResponse.data;

    if (req.aborted || res.destroyed) {
      upstream.destroy();
      return;
    }

    res.status(status).set(headers);

    await pipelineAsync(upstream, res);
  } catch (error) {
    if (upstream && !upstream.destroyed) upstream.destroy();

    if (req.aborted || res.destroyed) return;

    console.error("STREAM ERROR:", error.message);

    if (!res.headersSent) {
      const status = statusOf(error);

      res.status(
        status === 404 ? 404 :
        status === 403 ? 403 : 502
      ).send(
        status === 404 ? "Video not found." :
        status === 403 ? "Google Drive denied access to this video." :
        "Could not stream video from Google Drive."
      );
    } else {
      res.destroy(error);
    }
  }
});

app.use((err, req, res, next) => {
  console.error("SERVER ERROR:", err.message);

  if (err instanceof multer.MulterError) {
    if (err.code === "LIMIT_FILE_SIZE") {
      return res.status(413).json({
        success: false,
        error: "The video or thumbnail is too large. Maximum size is 1 GB per file."
      });
    }

    return res.status(400).json({
      success: false,
      error: err.message
    });
  }

  if (!res.headersSent && !res.destroyed) {
    res.status(500).json({
      success: false,
      error: "Server error."
    });
  }
});

app.listen(PORT, "0.0.0.0", () => {
  console.log("ThoVid Google Drive Upload Server started.");
  console.log("Port:", PORT);
  console.log("Health endpoint: /health");
  console.log("Auth endpoint: /auth/status");
  console.log("Upload endpoint: /upload");
  console.log("Delete endpoint: /delete/:fileId");
  console.log("Thumbnail endpoint: /thumbnail/:fileId");
  console.log("Stream endpoint: /stream/:fileId");
  console.log("Maximum upload size: 1 GB");
  console.log("FFmpeg:", ffmpegPath ? "available" : "NOT FOUND");
});
