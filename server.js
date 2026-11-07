
const express = require("express");
const cors = require("cors");
const multer = require("multer");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const { pipeline } = require("stream");
const { promisify } = require("util");
const { google } = require("googleapis");
const { authenticate } = require("@google-cloud/local-auth");
const http = require("http");
const { spawn } = require("child_process");
const ffmpegPath = require("ffmpeg-static");
const WebSocket = require("ws");
const firebaseAdmin = require("firebase-admin");

const app = express();
const PORT = process.env.PORT || 3000;

let firebaseAdminReady = false;

try {
    if (
        process.env.FIREBASE_SERVICE_ACCOUNT_JSON &&
        process.env.FIREBASE_DATABASE_URL
    ) {
        const serviceAccount = JSON.parse(
            process.env.FIREBASE_SERVICE_ACCOUNT_JSON
        );

        firebaseAdmin.initializeApp({
            credential: firebaseAdmin.credential.cert(serviceAccount),
            databaseURL: process.env.FIREBASE_DATABASE_URL
        });

        firebaseAdminReady = true;
    } else {
        console.warn(
            "Live streaming disabled: Firebase Admin environment variables are missing."
        );
    }
} catch (error) {
    console.error(
        "Firebase Admin initialization failed:",
        error.message
    );
}

const ROOT = __dirname;
const UPLOAD_DIR = path.join(ROOT, "upload");
const CREDENTIALS_PATH = path.join(ROOT, "credentials.json");
const TOKEN_PATH = path.join(ROOT, "token.json");

const SCOPES = [
    "https://www.googleapis.com/auth/drive.file"
];

const MAX_UPLOAD_BYTES = 1024 * 1024 * 1024;
const MAX_CONCURRENT_UPLOADS = 1;
const FFMPEG_TIMEOUT_MS = 45 * 60 * 1000;

const pipelineAsync = promisify(pipeline);

let drive = null;
let authPromise = null;
let activeUploads = 0;

fs.mkdirSync(UPLOAD_DIR, { recursive: true });

app.disable("x-powered-by");

const liveCors = cors({
    origin: "*",
    methods: ["GET", "HEAD", "POST", "DELETE", "OPTIONS"],
    allowedHeaders: [
        "Content-Type",
        "Range",
        "Authorization"
    ],
    exposedHeaders: [
        "Content-Length",
        "Content-Range",
        "Accept-Ranges",
        "Content-Type"
    ],
    optionsSuccessStatus: 204,
    maxAge: 86400
});

app.use(liveCors);
app.options(/.*/, liveCors);

app.use(express.json({ limit: "1mb" }));

const storage = multer.diskStorage({
    destination: (req, file, cb) => {
        cb(null, UPLOAD_DIR);
    },

    filename: (req, file, cb) => {
        const ext = path.extname(file.originalname);

        const name = path.basename(file.originalname, ext)
            .replace(/[^\w\- ]/g, "")
            .replace(/\s+/g, "-")
            .slice(0, 100) || "file";

        cb(
            null,
            `${Date.now()}-${crypto.randomBytes(6).toString("hex")}-${name}${ext}`
        );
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
    if (!file) return;

    try {
        if (fs.existsSync(file)) {
            fs.unlinkSync(file);
        }
    } catch (error) {
        console.error("Cleanup error:", error.message);
    }
}

// Convert uploads into broadly compatible MP4 files.
// H.264 Baseline + AAC is chosen for wider browser compatibility.
function transcodeToBrowserMp4(inputPath, outputPath) {
    return new Promise((resolve, reject) => {
        if (!ffmpegPath) {
            return reject(
                new Error(
                    "FFmpeg is unavailable. Install ffmpeg-static and redeploy."
                )
            );
        }

        const args = [
            "-hide_banner",
            "-loglevel", "error",
            "-nostdin",
            "-y",

            "-i", inputPath,

            "-map", "0:v:0",
            "-map", "0:a:0?",

            "-sn",
            "-dn",

            "-vf",
            "fps=30,scale=w='min(1280,iw)':h='min(720,ih)':force_original_aspect_ratio=decrease:force_divisible_by=2",

            "-c:v", "libx264",
            "-preset", "veryfast",
            "-crf", "22",

            "-pix_fmt", "yuv420p",
            "-profile:v", "baseline",
            "-level:v", "3.1",

            "-bf", "0",
            "-refs", "1",

            "-g", "60",
            "-keyint_min", "60",
            "-sc_threshold", "0",

            "-tag:v", "avc1",

            "-c:a", "aac",
            "-b:a", "128k",
            "-ar", "48000",
            "-ac", "2",

            "-max_muxing_queue_size", "1024",
            "-movflags", "+faststart",
            "-f", "mp4",

            outputPath
        ];

        let stderr = "";
        let settled = false;

        const child = spawn(ffmpegPath, args, {
            windowsHide: true,
            stdio: ["ignore", "ignore", "pipe"]
        });

        const timeout = setTimeout(() => {
            try {
                child.kill("SIGKILL");
            } catch {}

            finish(
                new Error(
                    "Video conversion timed out. Try a shorter or smaller video."
                )
            );
        }, FFMPEG_TIMEOUT_MS);

        function finish(error) {
            if (settled) return;

            settled = true;
            clearTimeout(timeout);

            if (error) {
                cleanup(outputPath);
                return reject(error);
            }

            try {
                const stat = fs.statSync(outputPath);

                if (!stat.isFile() || stat.size < 1024) {
                    throw new Error(
                        "FFmpeg created an empty or invalid MP4 file."
                    );
                }

                resolve({
                    path: outputPath,
                    size: stat.size
                });
            } catch (checkError) {
                cleanup(outputPath);
                reject(checkError);
            }
        }

        child.stderr.on("data", chunk => {
            stderr = (
                stderr + chunk.toString()
            ).slice(-6000);
        });

        child.on("error", error => {
            finish(
                new Error(
                    "Could not start FFmpeg: " + error.message
                )
            );
        });

        child.on("close", code => {
            if (code === 0) {
                finish(null);
            } else {
                finish(
                    new Error(
                        "Video conversion failed. " +
                        (stderr.trim() ||
                            "FFmpeg exit code: " + code)
                    )
                );
            }
        });
    });
}

function statusOf(error) {
    return Number(
        error?.response?.status ||
        error?.code ||
        0
    );
}

function validFileId(id) {
    return /^[a-zA-Z0-9_-]+$/.test(String(id || ""));
}

function safeUploadId(value) {
    const id = String(value || "").trim();

    return /^[a-zA-Z0-9_-]{8,100}$/.test(id)
        ? id
        : crypto.randomUUID();
}

function uploadGate(req, res, next) {
    if (activeUploads >= MAX_CONCURRENT_UPLOADS) {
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

    req.releaseUploadGate = release;

    res.once("finish", release);
    res.once("close", release);
    req.once("aborted", release);

    next();
}

async function getAuth() {
    if (authPromise) return authPromise;

    authPromise = (async () => {
        if (!fs.existsSync(CREDENTIALS_PATH)) {
            throw new Error("credentials.json not found.");
        }

        const credentials = JSON.parse(
            fs.readFileSync(CREDENTIALS_PATH, "utf8")
        );

        const config =
            credentials.installed ||
            credentials.web;

        // FIXED: The original code was missing this if statement.
        if (!config) {
            throw new Error(
                "credentials.json has no installed or web OAuth configuration."
            );
        }

        if (fs.existsSync(TOKEN_PATH)) {
            try {
                const saved = JSON.parse(
                    fs.readFileSync(TOKEN_PATH, "utf8")
                );

                const tokens =
                    saved.credentials ||
                    saved.tokens ||
                    saved;

                if (tokens?.access_token) {
                    const client = new google.auth.OAuth2(
                        config.client_id,
                        config.client_secret,
                        config.redirect_uris?.[0] ||
                            "http://localhost"
                    );

                    client.setCredentials(tokens);

                    client.on("tokens", refreshed => {
                        const updated = {
                            ...tokens,
                            ...refreshed
                        };

                        try {
                            fs.writeFileSync(
                                TOKEN_PATH,
                                JSON.stringify(
                                    { credentials: updated },
                                    null,
                                    2
                                )
                            );
                        } catch (error) {
                            console.error(
                                "Could not save refreshed token:",
                                error.message
                            );
                        }
                    });

                    return client;
                }
            } catch (error) {
                console.error(
                    "Saved Google token could not be loaded:",
                    error.message
                );
            }
        }

        if (process.env.RENDER) {
            throw new Error(
                "token.json is missing or invalid. Add a valid token.json as a Render Secret File."
            );
        }

        const client = await authenticate({
            keyfilePath: CREDENTIALS_PATH,
            scopes: SCOPES
        });

        if (!client.credentials?.access_token) {
            throw new Error(
                "Google OAuth did not return an access token."
            );
        }

        try {
            fs.writeFileSync(
                TOKEN_PATH,
                JSON.stringify(
                    { credentials: client.credentials },
                    null,
                    2
                )
            );
        } catch (error) {
            console.error(
                "Could not save token.json:",
                error.message
            );
        }

        return client;
    })();

    try {
        return await authPromise;
    } catch (error) {
        authPromise = null;
        throw error;
    }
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

async function findByAppProperty(key, value, mimeType) {
    const d = await getDrive();

    const safeKey = String(key).replace(/[^a-zA-Z0-9_-]/g, "");
    const safeValue = String(value).replace(/[^a-zA-Z0-9_-]/g, "");

    const mimeClause = mimeType
        ? ` and mimeType='${mimeType}'`
        : "";

    const result = await d.files.list({
        q: `appProperties has { key='${safeKey}' and value='${safeValue}' }${mimeClause} and trashed=false`,
        spaces: "drive",
        fields: "files(id,name,mimeType,size,parents,appProperties)",
        pageSize: 100
    });

    return result.data.files || [];
}

async function createOrFindVideoFolder(videoName, uploadId) {
    const existing = await findByAppProperty(
        "thovidUploadId",
        uploadId,
        "application/vnd.google-apps.folder"
    );

    if (existing.length) {
        return existing[0].id;
    }

    const d = await getDrive();
    const parentFolderId = await getUploadFolder();

    const folder = await d.files.create({
        requestBody: {
            name: videoName,
            mimeType: "application/vnd.google-apps.folder",
            parents: [parentFolderId],
            appProperties: {
                thovidUploadId: uploadId
            }
        },
        fields: "id"
    });

    return folder.data.id;
}

async function findExistingUpload(uploadId) {
    const matches = await findByAppProperty(
        "thovidUploadId",
        uploadId
    );

    return matches.find(
        file =>
            file.mimeType !==
            "application/vnd.google-apps.folder"
    ) || null;
}

async function findExistingThumbnail(uploadId) {
    const matches = await findByAppProperty(
        "thovidThumbnailFor",
        uploadId
    );

    return matches.find(
        file =>
            file.mimeType !==
            "application/vnd.google-apps.folder"
    ) || null;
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
        console.error(
            "Could not make Drive file public:",
            error.message
        );
    }
}

app.get("/", (req, res) => {
    res.type("text/plain").send(
        "ThoVid upload server is running."
    );
});

app.get("/health", (req, res) => {
    res.set("Cache-Control", "no-store");

    res.json({
        ok: true,
        service: "ThoVid Google Drive Server",
        uptimeSeconds: Math.round(process.uptime()),
        memoryBytes: process.memoryUsage().rss,
        activeUploads,
        playbackQuality: "720p",
        playbackFormat: "MP4/H.264 Baseline/AAC",
        ffmpegAvailable: !!ffmpegPath,
        liveStreamingEnabled: firebaseAdminReady,
        cors: "enabled"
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
        let convertedVideo = null;
        let localThumbnail = null;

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
            const uploadId = safeUploadId(req.body.uploadId);

            const videoName = String(
                req.body.name || videoFile.originalname
            ).slice(0, 240);

            let videoMeta = await findExistingUpload(uploadId);
            let fileId;
            let folderId;

            if (videoMeta) {
                fileId = videoMeta.id;
                folderId = videoMeta.parents?.[0] || null;

                // Existing uploads are reused. They are not converted again.
                console.log(
                    "Reusing existing upload:",
                    fileId
                );
            } else {
                convertedVideo = path.join(
                    UPLOAD_DIR,
                    `${Date.now()}-${crypto.randomBytes(8).toString("hex")}-browser.mp4`
                );

                console.log(
                    "Converting upload to compatible MP4..."
                );

                const converted = await transcodeToBrowserMp4(
                    localVideo,
                    convertedVideo
                );

                folderId = await createOrFindVideoFolder(
                    videoName,
                    uploadId
                );

                const storedVideoName =
                    path.parse(videoName).name.slice(0, 220) +
                    ".mp4";

                const result = await d.files.create({
                    requestBody: {
                        name: storedVideoName,
                        parents: [folderId],
                        description:
                            "ThoVid browser-compatible MP4 (H.264 Baseline/AAC)",
                        appProperties: {
                            thovidUploadId: uploadId,
                            thovidVideoCodec: "h264",
                            thovidAudioCodec: "aac",
                            thovidContainer: "mp4"
                        }
                    },

                    media: {
                        mimeType: "video/mp4",
                        body: fs.createReadStream(converted.path)
                    },

                    fields:
                        "id,name,mimeType,size,parents,appProperties"
                });

                videoMeta = result.data;
                fileId = videoMeta.id;

                if (!fileId) {
                    throw new Error(
                        "Google Drive did not return a video file ID."
                    );
                }

                await makePublic(fileId);

                console.log(
                    "Converted video uploaded:",
                    fileId,
                    "Size:",
                    converted.size
                );
            }

            let thumbnailMeta =
                await findExistingThumbnail(uploadId);

            let thumbnailFileId =
                thumbnailMeta?.id || null;

            if (
                !thumbnailFileId &&
                thumbnailFile &&
                localThumbnail &&
                folderId
            ) {
                const result = await d.files.create({
                    requestBody: {
                        name: String(
                            req.body.thumbnailName ||
                            thumbnailFile.originalname
                        ).slice(0, 240),

                        parents: [folderId],

                        description: "ThoVid video thumbnail",

                        appProperties: {
                            thovidThumbnailFor: uploadId
                        }
                    },

                    media: {
                        mimeType:
                            thumbnailFile.mimetype || "image/jpeg",

                        body: fs.createReadStream(localThumbnail)
                    },

                    fields:
                        "id,name,mimeType,size,appProperties"
                });

                thumbnailMeta = result.data;
                thumbnailFileId = thumbnailMeta.id;

                if (!thumbnailFileId) {
                    throw new Error(
                        "Google Drive did not return a thumbnail file ID."
                    );
                }

                await makePublic(thumbnailFileId);
            }

            cleanup(localVideo);
            localVideo = null;

            cleanup(convertedVideo);
            convertedVideo = null;

            cleanup(localThumbnail);
            localThumbnail = null;

            const protocol = String(
                req.headers["x-forwarded-proto"] ||
                req.protocol
            ).split(",")[0].trim();

            const baseUrl =
                `${protocol}://${req.get("host")}`;

            const thumbnailDriveUrl = thumbnailFileId
                ? `https://drive.google.com/file/d/${thumbnailFileId}/view`
                : null;

            res.set("Cache-Control", "no-store");

            res.json({
                success: true,
                uploadId,
                fileId,

                name: videoMeta.name || videoName,

                mimeType: "video/mp4",
                size: videoMeta.size || videoFile.size,

                videoCodec: "h264",
                audioCodec: "aac",
                container: "mp4",

                driveUrl:
                    `https://drive.google.com/file/d/${fileId}/view`,

                previewUrl:
                    `https://drive.google.com/file/d/${fileId}/preview`,

                streamUrl:
                    `${baseUrl}/stream/${fileId}`,

                playbackQuality: "720p",
                playbackFormat: "MP4",

                lowQualityFileId: null,

                thumbnailFileId,
                thumbnailDriveUrl,

                thumbnailPreviewUrl: thumbnailFileId
                    ? `${baseUrl}/thumbnail/${thumbnailFileId}`
                    : null
            });

            console.log("Upload complete:", fileId);
        } catch (error) {
            console.error(
                "UPLOAD ERROR:",
                error.message || error
            );

            cleanup(localVideo);
            cleanup(convertedVideo);
            cleanup(localThumbnail);

            if (!res.headersSent && !res.destroyed) {
                res.status(500).json({
                    success: false,
                    error: error.message || "Upload failed."
                });
            }
        } finally {
            req.releaseUploadGate?.();
        }
    }
);

app.delete("/delete/:fileId", async (req, res) => {
    try {
        const fileId = String(
            req.params.fileId || ""
        ).trim();

        const thumbnailFileId = String(
            req.query.thumbnailFileId || ""
        ).trim();

        if (!validFileId(fileId)) {
            return res.status(400).json({
                success: false,
                error: "Invalid Google Drive video file ID."
            });
        }

        if (
            thumbnailFileId &&
            !validFileId(thumbnailFileId)
        ) {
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

            parentFolderId =
                meta.data.parents?.[0] || null;

            linkedLowQualityId =
                meta.data.appProperties?.thovid240pId || null;
        } catch (error) {
            if (statusOf(error) !== 404) throw error;
        }

        if (
            linkedLowQualityId &&
            validFileId(linkedLowQualityId)
        ) {
            try {
                await d.files.delete({
                    fileId: linkedLowQualityId
                });
            } catch (error) {
                if (statusOf(error) !== 404) {
                    console.error(
                        "Could not delete low-quality copy:",
                        error.message
                    );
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
                    error:
                        "Google Drive denied permission to delete this video."
                });
            } else {
                throw error;
            }
        }

        if (thumbnailFileId) {
            try {
                await d.files.delete({
                    fileId: thumbnailFileId
                });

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
                        error:
                            "Video deleted, but Google Drive denied thumbnail deletion."
                    });
                } else {
                    throw error;
                }
            }
        }

        if (parentFolderId) {
            try {
                const children = await d.files.list({
                    q:
                        `'${parentFolderId}' in parents and trashed=false`,
                    spaces: "drive",
                    fields: "files(id,name)",
                    pageSize: 100
                });

                if (!(children.data.files || []).length) {
                    await d.files.delete({
                        fileId: parentFolderId
                    });

                    folderDeleted = true;
                }
            } catch (error) {
                if (statusOf(error) !== 404) {
                    console.error(
                        "Folder cleanup error:",
                        error.message
                    );
                }
            }
        }

        res.json({
            success: true,
            deleted: true,
            videoDeleted,

            thumbnailDeleted: thumbnailFileId
                ? thumbnailDeleted
                : false,

            thumbnailAlreadyDeleted,
            folderDeleted,

            fileId,
            thumbnailFileId: thumbnailFileId || null
        });
    } catch (error) {
        console.error(
            "DRIVE DELETE ERROR:",
            error.message
        );

        res.status(500).json({
            success: false,
            error:
                error.message ||
                "Could not delete Google Drive files."
        });
    }
});

app.get(
    ["/thumbnail/:fileId", "/thumbnail/:fileId/"],
    async (req, res) => {
        let upstream = null;

        try {
            const fileId = String(
                req.params.fileId || ""
            ).trim();

            if (!validFileId(fileId)) {
                return res.status(400).send(
                    "Invalid thumbnail file ID."
                );
            }

            const d = await getDrive();

            const meta = await d.files.get({
                fileId,
                fields: "id,mimeType"
            });

            if (req.method === "HEAD") {
                return res.status(200).set({
                    "Content-Type":
                        meta.data.mimeType || "image/jpeg",
                    "Cache-Control":
                        "public, max-age=604800",
                    "X-Content-Type-Options": "nosniff"
                }).end();
            }

            const result = await d.files.get(
                { fileId, alt: "media" },
                { responseType: "stream" }
            );

            upstream = result.data;

            if (req.aborted || res.destroyed) {
                upstream.destroy();
                return;
            }

            res.status(200).set({
                "Content-Type":
                    meta.data.mimeType || "image/jpeg",

                "Cache-Control":
                    "public, max-age=604800, stale-while-revalidate=86400",

                "X-Content-Type-Options": "nosniff"
            });

            await pipelineAsync(upstream, res);
        } catch (error) {
            if (upstream && !upstream.destroyed) {
                upstream.destroy();
            }

            if (req.aborted || res.destroyed) return;

            console.error(
                "THUMBNAIL ERROR:",
                error.message
            );

            if (!res.headersSent) {
                res.status(
                    statusOf(error) === 404 ? 404 : 502
                ).send("Could not load thumbnail.");
            } else {
                res.destroy();
            }
        }
    }
);

app.head(
    ["/thumbnail/:fileId", "/thumbnail/:fileId/"],
    async (req, res) => {
        try {
            const fileId = String(
                req.params.fileId || ""
            ).trim();

            if (!validFileId(fileId)) {
                return res.status(400).end();
            }

            const d = await getDrive();

            const meta = await d.files.get({
                fileId,
                fields: "id,mimeType"
            });

            res.status(200).set({
                "Content-Type":
                    meta.data.mimeType || "image/jpeg",
                "Cache-Control": "public, max-age=604800"
            }).end();
        } catch {
            res.status(502).end();
        }
    }
);

async function handleVideoStream(req, res) {
    let upstream = null;

    try {
        const fileId = String(
            req.params.fileId || ""
        ).trim();

        if (!validFileId(fileId)) {
            return res.status(400).send("Invalid file ID.");
        }

        const d = await getDrive();

        const meta = await d.files.get({
            fileId,
            fields: "id,name,mimeType,size"
        });

        const size = Number(meta.data.size || 0);

        if (!Number.isSafeInteger(size) || size <= 0) {
            return res.status(404).send(
                "Video size is unavailable."
            );
        }

        const rangeHeader = req.headers.range;

        let start = 0;
        let end = size - 1;
        let status = 200;

        if (rangeHeader) {
            const match = /^bytes=(\d*)-(\d*)$/.exec(
                String(rangeHeader).trim()
            );

            if (
                !match ||
                String(rangeHeader).includes(",") ||
                (!match[1] && !match[2])
            ) {
                return res.status(416)
                    .set("Content-Range", `bytes */${size}`)
                    .end();
            }

            if (!match[1]) {
                const suffix = Number(match[2]);

                if (
                    !Number.isSafeInteger(suffix) ||
                    suffix <= 0
                ) {
                    return res.status(416)
                        .set("Content-Range", `bytes */${size}`)
                        .end();
                }

                start = Math.max(0, size - suffix);
            } else {
                start = Number(match[1]);

                end = match[2]
                    ? Number(match[2])
                    : size - 1;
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
            "Content-Type": "video/mp4",
            "Content-Length": String(end - start + 1),
            "Accept-Ranges": "bytes",
            "Cache-Control": "public, max-age=86400",
            "Content-Disposition": "inline",
            "X-Content-Type-Options": "nosniff"
        };

        if (status === 206) {
            headers["Content-Range"] =
                `bytes ${start}-${end}/${size}`;
        }

        // HEAD requests return metadata without downloading the video.
        if (req.method === "HEAD") {
            return res.status(status).set(headers).end();
        }

        const result = await d.files.get(
            {
                fileId,
                alt: "media"
            },
            {
                responseType: "stream",
                headers: rangeHeader
                    ? {
                        Range: `bytes=${start}-${end}`
                    }
                    : {}
            }
        );

        upstream = result.data;

        if (req.aborted || res.destroyed) {
            upstream.destroy();
            return;
        }

        res.status(status).set(headers);

        await pipelineAsync(upstream, res);
    } catch (error) {
        if (upstream && !upstream.destroyed) {
            upstream.destroy();
        }

        if (req.aborted || res.destroyed) return;

        console.error(
            "STREAM ERROR:",
            error.message
        );

        if (!res.headersSent) {
            const status = statusOf(error);

            res.status(
                status === 404 ? 404 :
                status === 403 ? 403 :
                502
            ).send(
                status === 404
                    ? "Video not found."
                    : status === 403
                        ? "Google Drive denied access to this video."
                        : "Could not stream video from Google Drive."
            );
        } else {
            res.destroy();
        }
    }
}

app.get(
    ["/stream/:fileId", "/stream/:fileId/"],
    handleVideoStream
);

app.head(
    ["/stream/:fileId", "/stream/:fileId/"],
    handleVideoStream
);

// LIVESTREAMING

const liveRooms = new Map();
const MAX_LIVE_VIEWERS = 4;
const LIVE_WS_PATH = "/live-signal";

function validLiveId(id) {
    return /^[a-f0-9]{32}$/.test(String(id || ""));
}

async function getBearerUser(req) {
    if (!firebaseAdminReady) {
        throw new Error(
            "Firebase Admin is not configured."
        );
    }

    const header = String(
        req.headers.authorization || ""
    );

    const match = /^Bearer\s+(.+)$/i.exec(header);

    if (!match) {
        throw new Error("Sign in is required.");
    }

    return firebaseAdmin.auth().verifyIdToken(match[1]);
}

app.get("/live/config", (req, res) => {
    res.set("Cache-Control", "no-store");

    res.json({
        enabled: firebaseAdminReady,
        signalingPath: LIVE_WS_PATH,
        maxViewers: MAX_LIVE_VIEWERS,
        transport: "WebRTC peer-to-peer",

        message: firebaseAdminReady
            ? "WebRTC signaling is configured. A public STUN/TURN configuration may still be needed for some networks."
            : "Configure Firebase Admin environment variables in Render."
    });
});

app.post("/live/create", async (req, res) => {
    try {
        const user = await getBearerUser(req);

        const channelId = String(
            req.body?.channelId || ""
        ).slice(0, 150);

        if (!channelId) {
            return res.status(400).json({
                success: false,
                error: "A channel is required."
            });
        }

        const channelSnap = await firebaseAdmin
            .database()
            .ref("channels")
            .child(channelId)
            .get();

        if (
            !channelSnap.exists() ||
            (
                channelSnap.val()?.ownerId !== user.uid &&
                user.email !== "thomaxthan4@gmail.com"
            )
        ) {
            return res.status(403).json({
                success: false,
                error:
                    "You can only start a livestream from your own channel."
            });
        }

        const streamId = crypto.randomBytes(16).toString("hex");

        const session = {
            streamId,
            ownerId: user.uid,
            ownerEmail: user.email || "",
            channelId,

            title: String(
                req.body?.title || "Live stream"
            ).slice(0, 100),

            status: "waiting",
            createdAt: Date.now(),
            viewerCount: 0
        };

        await firebaseAdmin
            .database()
            .ref("liveStreams")
            .child(streamId)
            .set(session);

        liveRooms.set(streamId, {
            publisher: null,
            viewers: new Map(),
            ownerId: user.uid
        });

        res.set("Cache-Control", "no-store");

        res.json({
            success: true,
            streamId,

            viewerUrl:
                String(req.headers.origin || "") +
                "?live=" + streamId,

            maxViewers: MAX_LIVE_VIEWERS
        });
    } catch (error) {
        res.status(401).json({
            success: false,
            error:
                error.message ||
                "Could not create live stream."
        });
    }
});

app.get("/live/status/:streamId", async (req, res) => {
    try {
        const streamId = String(
            req.params.streamId || ""
        );

        if (!validLiveId(streamId)) {
            return res.status(400).json({
                success: false,
                error: "Invalid stream ID."
            });
        }

        const snap = await firebaseAdmin
            .database()
            .ref("liveStreams")
            .child(streamId)
            .get();

        if (!snap.exists()) {
            return res.status(404).json({
                success: false,
                error: "Live stream not found."
            });
        }

        const value = snap.val();

        res.set("Cache-Control", "no-store");

        res.json({
            success: true,
            streamId,
            title: value.title || "Live stream",
            status: value.status,
            channelId: value.channelId,
            viewerCount: Number(value.viewerCount || 0)
        });
    } catch (error) {
        res.status(500).json({
            success: false,
            error: "Could not read live stream status."
        });
    }
});

app.post("/live/end/:streamId", async (req, res) => {
    try {
        const user = await getBearerUser(req);

        const streamId = String(
            req.params.streamId || ""
        );

        if (!validLiveId(streamId)) {
            return res.status(400).json({
                success: false,
                error: "Invalid stream ID."
            });
        }

        const ref = firebaseAdmin
            .database()
            .ref("liveStreams")
            .child(streamId);

        const snap = await ref.get();

        if (!snap.exists()) {
            return res.status(404).json({
                success: false,
                error: "Live stream not found."
            });
        }

        if (
            snap.val().ownerId !== user.uid &&
            user.email !== "thomaxthan4@gmail.com"
        ) {
            return res.status(403).json({
                success: false,
                error: "You cannot end this stream."
            });
        }

        await ref.update({
            status: "ended",
            endedAt: Date.now(),
            viewerCount: 0
        });

        const room = liveRooms.get(streamId);

        if (room) {
            for (const peer of room.viewers.values()) {
                wsSend(peer.ws, {
                    type: "stream-ended"
                });

                try {
                    peer.ws.close();
                } catch {}
            }

            if (room.publisher) {
                wsSend(room.publisher.ws, {
                    type: "stream-ended"
                });

                try {
                    room.publisher.ws.close();
                } catch {}
            }

            liveRooms.delete(streamId);
        }

        res.json({ success: true });
    } catch (error) {
        res.status(401).json({
            success: false,
            error:
                error.message ||
                "Could not end stream."
        });
    }
});

const server = http.createServer(app);

const wss = new WebSocket.Server({
    noServer: true,
    maxPayload: 1024 * 1024
});

server.on("upgrade", (request, socket, head) => {
    let pathname = "";

    try {
        pathname = new URL(
            request.url,
            "http://localhost"
        ).pathname;
    } catch {}

    if (pathname !== LIVE_WS_PATH) {
        socket.destroy();
        return;
    }

    wss.handleUpgrade(
        request,
        socket,
        head,
        ws => wss.emit("connection", ws, request)
    );
});

function wsSend(ws, value) {
    if (
        ws &&
        ws.readyState === WebSocket.OPEN
    ) {
        ws.send(JSON.stringify(value));
    }
}

async function updateLiveViewerCount(streamId, room) {
    const count = room.viewers.size;

    try {
        await firebaseAdmin
            .database()
            .ref("liveStreams")
            .child(streamId)
            .update({
                viewerCount: count
            });
    } catch (error) {
        console.warn(
            "Could not update live viewer count:",
            error.message
        );
    }
}

wss.on("connection", ws => {
    let client = null;

    let authTimer = setTimeout(() => {
        wsSend(ws, {
            type: "error",
            message: "Authentication timed out."
        });

        ws.close();
    }, 10000);

    ws.on("message", async raw => {
        let message;

        try {
            message = JSON.parse(raw.toString());
        } catch {
            return wsSend(ws, {
                type: "error",
                message: "Invalid message."
            });
        }

        if (!client) {
            if (
                message.type !== "auth" ||
                !message.token ||
                !validLiveId(message.streamId) ||
                !["publisher", "viewer"].includes(message.role)
            ) {
                wsSend(ws, {
                    type: "error",
                    message: "Invalid live connection request."
                });

                ws.close();
                return;
            }

            try {
                const decoded = await firebaseAdmin
                    .auth()
                    .verifyIdToken(String(message.token));

                const snap = await firebaseAdmin
                    .database()
                    .ref("liveStreams")
                    .child(message.streamId)
                    .get();

                if (!snap.exists()) {
                    throw new Error(
                        "Live stream does not exist."
                    );
                }

                const session = snap.val();

                const room = liveRooms.get(message.streamId) || {
                    publisher: null,
                    viewers: new Map(),
                    ownerId: session.ownerId
                };

                liveRooms.set(message.streamId, room);

                if (message.role === "publisher") {
                    if (
                        session.ownerId !== decoded.uid &&
                        decoded.email !== "thomaxthan4@gmail.com"
                    ) {
                        throw new Error(
                            "Only the stream owner can publish."
                        );
                    }

                    if (
                        room.publisher &&
                        room.publisher.ws.readyState === WebSocket.OPEN
                    ) {
                        throw new Error(
                            "A creator is already connected."
                        );
                    }

                    client = {
                        id: crypto.randomBytes(8).toString("hex"),
                        uid: decoded.uid,
                        role: "publisher",
                        streamId: message.streamId,
                        ws
                    };

                    room.publisher = client;

                    await firebaseAdmin
                        .database()
                        .ref("liveStreams")
                        .child(message.streamId)
                        .update({
                            status: "live",
                            startedAt: Date.now()
                        });

                    wsSend(ws, {
                        type: "ready",
                        clientId: client.id,
                        role: "publisher"
                    });
                } else {
                    if (
                        session.status !== "live" ||
                        !room.publisher ||
                        room.publisher.ws.readyState !== WebSocket.OPEN
                    ) {
                        throw new Error(
                            "This stream is not live right now."
                        );
                    }

                    if (
                        room.viewers.size >= MAX_LIVE_VIEWERS
                    ) {
                        throw new Error(
                            "This stream has reached its viewer limit."
                        );
                    }

                    client = {
                        id: crypto.randomBytes(8).toString("hex"),
                        uid: decoded.uid,
                        role: "viewer",
                        streamId: message.streamId,
                        ws
                    };

                    room.viewers.set(client.id, client);

                    wsSend(ws, {
                        type: "ready",
                        clientId: client.id,
                        role: "viewer"
                    });

                    wsSend(room.publisher.ws, {
                        type: "viewer-joined",
                        clientId: client.id
                    });

                    await updateLiveViewerCount(
                        message.streamId,
                        room
                    );
                }

                clearTimeout(authTimer);
            } catch (error) {
                wsSend(ws, {
                    type: "error",
                    message:
                        error.message ||
                        "Could not join stream."
                });

                ws.close();
            }

            return;
        }

        const room = liveRooms.get(client.streamId);

        if (!room) {
            return wsSend(ws, {
                type: "error",
                message: "The stream has ended."
            });
        }

        if (
            message.type === "request-offer" &&
            client.role === "viewer"
        ) {
            if (room.publisher) {
                wsSend(room.publisher.ws, {
                    type: "viewer-joined",
                    clientId: client.id
                });
            }

            return;
        }

        if (
            message.type === "signal" &&
            typeof message.to === "string"
        ) {
            const target =
                client.role === "publisher"
                    ? room.viewers.get(message.to)
                    : room.publisher;

            if (
                !target ||
                (
                    client.role === "viewer" &&
                    message.to !== target.id
                )
            ) {
                return;
            }

            if (
                !message.data ||
                !["offer", "answer", "ice"].includes(
                    message.data.type
                )
            ) {
                return;
            }

            wsSend(target.ws, {
                type: "signal",
                from: client.id,
                data: message.data
            });

            return;
        }

        if (
            message.type === "publisher-ended" &&
            client.role === "publisher"
        ) {
            try {
                await firebaseAdmin
                    .database()
                    .ref("liveStreams")
                    .child(client.streamId)
                    .update({
                        status: "ended",
                        endedAt: Date.now(),
                        viewerCount: 0
                    });
            } catch {}

            for (const viewer of room.viewers.values()) {
                wsSend(viewer.ws, {
                    type: "stream-ended"
                });

                try {
                    viewer.ws.close();
                } catch {}
            }

            liveRooms.delete(client.streamId);
        }
    });

    ws.on("close", async () => {
        clearTimeout(authTimer);

        if (!client) return;

        const room = liveRooms.get(client.streamId);

        if (!room) return;

        if (
            client.role === "publisher" &&
            room.publisher?.id === client.id
        ) {
            room.publisher = null;

            try {
                await firebaseAdmin
                    .database()
                    .ref("liveStreams")
                    .child(client.streamId)
                    .update({
                        status: "ended",
                        endedAt: Date.now(),
                        viewerCount: 0
                    });
            } catch {}

            for (const viewer of room.viewers.values()) {
                wsSend(viewer.ws, {
                    type: "stream-ended"
                });

                try {
                    viewer.ws.close();
                } catch {}
            }

            liveRooms.delete(client.streamId);
        } else {
            room.viewers.delete(client.id);

            await updateLiveViewerCount(
                client.streamId,
                room
            );

            if (
                !room.publisher &&
                room.viewers.size === 0
            ) {
                liveRooms.delete(client.streamId);
            }
        }
    });
});

// ERROR HANDLER

app.use((err, req, res, next) => {
    console.error(
        "SERVER ERROR:",
        err.message
    );

    req.releaseUploadGate?.();

    if (err instanceof multer.MulterError) {
        if (err.code === "LIMIT_FILE_SIZE") {
            return res.status(413).json({
                success: false,
                error:
                    "The video or thumbnail is too large. Maximum size is 1 GB per file."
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

// START SERVER

server.listen(PORT, "0.0.0.0", () => {
    console.log("ThoVid server started.");
    console.log("Port:", PORT);
    console.log("Health endpoint: /health");
    console.log("FFmpeg:", ffmpegPath || "NOT FOUND");
    console.log("Playback: MP4 / H.264 Baseline / AAC / 720p");
    console.log("WebRTC signaling: /live-signal");
    console.log(
        "Maximum live viewers per stream:",
        MAX_LIVE_VIEWERS
    );
});
