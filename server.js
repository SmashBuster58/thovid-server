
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

const app = express();
const PORT = process.env.PORT || 3000;

const ROOT = __dirname;
const UPLOAD_DIR = path.join(ROOT, "upload");
const CREDENTIALS_PATH = path.join(ROOT, "credentials.json");
const TOKEN_PATH = path.join(ROOT, "token.json");

const SCOPES = [
    "https://www.googleapis.com/auth/drive.file"
];

const MAX_UPLOAD_BYTES = 1024 * 1024 * 1024;
const MAX_CONCURRENT_UPLOADS = 1;

const pipelineAsync = promisify(pipeline);

let drive = null;
let authPromise = null;
let activeUploads = 0;

fs.mkdirSync(UPLOAD_DIR, { recursive: true });

app.disable("x-powered-by");

app.use(cors({
    origin: true,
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
    ]
}));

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

        const config = credentials.installed || credentials.web;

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
                        config.redirect_uris?.[0] || "http://localhost"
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

    if (existing.length) return existing[0].id;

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
        fields: "id,name"
    });

    return folder.data.id;
}

async function findExistingUpload(uploadId) {
    const matches = await findByAppProperty(
        "thovidUploadId",
        uploadId
    );

    return matches.find(
        file => file.mimeType !== "application/vnd.google-apps.folder"
    ) || null;
}

async function findExistingThumbnail(uploadId) {
    const matches = await findByAppProperty(
        "thovidThumbnailFor",
        uploadId
    );

    return matches.find(
        file => file.mimeType !== "application/vnd.google-apps.folder"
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
        playbackQuality: "original"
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
            } else {
                folderId = await createOrFindVideoFolder(
                    videoName,
                    uploadId
                );

                const result = await d.files.create({
                    requestBody: {
                        name: videoName,
                        parents: [folderId],
                        description: "ThoVid video",
                        appProperties: {
                            thovidUploadId: uploadId
                        }
                    },
                    media: {
                        mimeType:
                            videoFile.mimetype ||
                            "application/octet-stream",
                        body: fs.createReadStream(localVideo)
                    },
                    fields: "id,name,mimeType,size,parents,appProperties"
                });

                videoMeta = result.data;
                fileId = videoMeta.id;

                if (!fileId) {
                    throw new Error(
                        "Google Drive did not return a video file ID."
                    );
                }

                await makePublic(fileId);
            }

            let thumbnailMeta = await findExistingThumbnail(uploadId);
            let thumbnailFileId = thumbnailMeta?.id || null;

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
                    fields: "id,name,mimeType,size,appProperties"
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

            cleanup(localThumbnail);
            localThumbnail = null;

            const protocol = String(
                req.headers["x-forwarded-proto"] || req.protocol
            ).split(",")[0].trim();

            const baseUrl = `${protocol}://${req.get("host")}`;

            const thumbnailDriveUrl = thumbnailFileId
                ? `https://drive.google.com/file/d/${thumbnailFileId}/view`
                : null;

            res.set("Cache-Control", "no-store");

            res.json({
                success: true,
                uploadId,
                fileId,
                name: videoMeta.name || videoName,
                mimeType:
                    videoMeta.mimeType ||
                    videoFile.mimetype ||
                    "application/octet-stream",
                size: videoMeta.size || videoFile.size,
                driveUrl:
                    `https://drive.google.com/file/d/${fileId}/view`,
                previewUrl:
                    `https://drive.google.com/file/d/${fileId}/preview`,
                streamUrl: `${baseUrl}/stream/${fileId}`,
                playbackQuality: "original",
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
                    error: "Google Drive denied permission to delete this video."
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
        console.error("DRIVE DELETE ERROR:", error.message);

        res.status(500).json({
            success: false,
            error: error.message || "Could not delete Google Drive files."
        });
    }
});

app.get(
    ["/thumbnail/:fileId", "/thumbnail/:fileId/"],
    async (req, res) => {
        let upstream = null;

        try {
            const fileId = String(req.params.fileId || "").trim();

            if (!validFileId(fileId)) {
                return res.status(400).send("Invalid thumbnail file ID.");
            }

            const d = await getDrive();

            const meta = await d.files.get({
                fileId,
                fields: "id,mimeType"
            });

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
                "Content-Type": meta.data.mimeType || "image/jpeg",
                "Cache-Control": "public, max-age=604800, stale-while-revalidate=86400",
                "X-Content-Type-Options": "nosniff"
            });

            await pipelineAsync(upstream, res);
        } catch (error) {
            if (upstream && !upstream.destroyed) {
                upstream.destroy();
            }

            if (req.aborted || res.destroyed) return;

            console.error("THUMBNAIL ERROR:", error.message);

            if (!res.headersSent) {
                res.status(statusOf(error) === 404 ? 404 : 502)
                    .send("Could not load thumbnail.");
            } else {
                res.destroy();
            }
        }
    }
);

app.get("/stream/:fileId", async (req, res) => {
    let upstream = null;

    try {
        const fileId = String(req.params.fileId || "").trim();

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

                if (!Number.isSafeInteger(suffix) || suffix <= 0) {
                    return res.status(416)
                        .set("Content-Range", `bytes */${size}`)
                        .end();
                }

                start = Math.max(0, size - suffix);
            } else {
                start = Number(match[1]);
                end = match[2] ? Number(match[2]) : size - 1;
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
            headers["Content-Range"] =
                `bytes ${start}-${end}/${size}`;
        }

        const options = {
            responseType: "stream"
        };

        if (rangeHeader) {
            options.headers = {
                Range: `bytes=${start}-${end}`
            };
        }

        const result = await d.files.get(
            { fileId, alt: "media" },
            options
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

        console.error("STREAM ERROR:", error.message);

        if (!res.headersSent) {
            const status = statusOf(error);

            res.status(
                status === 404 ? 404 :
                status === 403 ? 403 :
                502
            ).send(
                status === 404 ? "Video not found." :
                status === 403 ? "Google Drive denied access to this video." :
                "Could not stream video from Google Drive."
            );
        } else {
            res.destroy();
        }
    }
});

app.use((err, req, res, next) => {
    console.error("SERVER ERROR:", err.message);

    req.releaseUploadGate?.();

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
    console.log("ThoVid Google Drive Server started.");
    console.log("Port:", PORT);
    console.log("Health endpoint: /health");
    console.log("Auth endpoint: /auth/status");
    console.log("Upload endpoint: /upload");
    console.log("Delete endpoint: /delete/:fileId");
    console.log("Thumbnail endpoint: /thumbnail/:fileId");
    console.log("Stream endpoint: /stream/:fileId");
    console.log("Maximum upload size: 1 GB");
});
