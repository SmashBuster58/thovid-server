const express=require("express");
const cors=require("cors");
const multer=require("multer");
const fs=require("fs");
const path=require("path");
const {google}=require("googleapis");
const {authenticate}=require("@google-cloud/local-auth");

const app=express();
const PORT=process.env.PORT||3000;
const ROOT=__dirname;
const UPLOAD_DIR=path.join(ROOT,"upload");
const CREDENTIALS_PATH=path.join(ROOT,"credentials.json");
const TOKEN_PATH=path.join(ROOT,"token.json");
const SCOPES=["https://www.googleapis.com/auth/drive.file"];

if(!fs.existsSync(UPLOAD_DIR))fs.mkdirSync(UPLOAD_DIR,{recursive:true});

app.use(cors({
 origin:true,
 methods:["GET","POST","DELETE","OPTIONS"],
 allowedHeaders:["Content-Type","Range","Authorization"],
 exposedHeaders:["Content-Length","Content-Range","Accept-Ranges","Content-Type"]
}));

app.use(express.json());

const storage=multer.diskStorage({
 destination:(req,file,cb)=>cb(null,UPLOAD_DIR),
 filename:(req,file,cb)=>{
  const ext=path.extname(file.originalname);
  const name=path.basename(file.originalname,ext)
   .replace(/[^\w\- ]/g,"")
   .replace(/\s+/g,"-")
   .slice(0,100)||"file";

  cb(null,Date.now()+"-"+name+ext);
 }
});

const upload=multer({
 storage,
 limits:{
  fileSize:1*1024*1024*1024
 }
});

let drive=null;

function cleanup(file){
 try{
  if(file&&fs.existsSync(file))fs.unlinkSync(file);
 }catch(e){
  console.error("Cleanup error:",e.message);
 }
}

async function getAuth(){
 if(!fs.existsSync(CREDENTIALS_PATH))
  throw new Error("credentials.json not found.");

 const credentials=JSON.parse(
  fs.readFileSync(CREDENTIALS_PATH,"utf8")
 );

 const installed=credentials.installed||credentials.web;

 if(!installed)
  throw new Error(
   "credentials.json does not contain installed or web OAuth credentials."
  );

 if(fs.existsSync(TOKEN_PATH)){
  try{
   const saved=JSON.parse(
    fs.readFileSync(TOKEN_PATH,"utf8")
   );

   const token=saved.credentials||saved.tokens||saved;

   if(token&&token.access_token){
    const auth=new google.auth.OAuth2(
     installed.client_id,
     installed.client_secret,
     installed.redirect_uris?.[0]||"http://localhost"
    );

    auth.setCredentials(token);

    if(token.refresh_token){
     auth.on("tokens",tokens=>{
      const updated={
       ...token,
       ...tokens
      };

      try{
       fs.writeFileSync(
        TOKEN_PATH,
        JSON.stringify({credentials:updated},null,2)
       );
      }catch(e){
       console.log(
        "Token refresh save skipped:",
        e.message
       );
      }
     });
    }

    return auth;
   }
  }catch(e){
   console.log(
    "Saved token could not be used:",
    e.message
   );
  }
 }

 if(process.env.RENDER){
  throw new Error(
   "token.json is missing or invalid. Add your Google token.json as a Render Secret File."
  );
 }

 console.log("Opening Google authorization...");

 const auth=await authenticate({
  keyfilePath:CREDENTIALS_PATH,
  scopes:SCOPES
 });

 if(!auth.credentials?.access_token)
  throw new Error(
   "Google OAuth did not return an access token."
  );

 try{
  fs.writeFileSync(
   TOKEN_PATH,
   JSON.stringify(
    {credentials:auth.credentials},
    null,
    2
   )
  );
 }catch(e){
  console.log(
   "Could not save token:",
   e.message
  );
 }

 console.log("Google authorization successful.");

 return auth;
}

async function getDrive(){
 if(drive)return drive;

 const auth=await getAuth();

 console.log(
  "Drive auth:",
  auth.credentials?.access_token
   ?"ACCESS TOKEN FOUND"
   :"NO ACCESS TOKEN"
 );

 drive=google.drive({
  version:"v3",
  auth
 });

 return drive;
}

async function getUploadFolder(){
 const d=await getDrive();

 const result=await d.files.list({
  q:"name='ThoVid Uploads' and mimeType='application/vnd.google-apps.folder' and trashed=false",
  spaces:"drive",
  fields:"files(id,name)",
  pageSize:10
 });

 if(result.data.files?.length)
  return result.data.files[0].id;

 const folder=await d.files.create({
  requestBody:{
   name:"ThoVid Uploads",
   mimeType:"application/vnd.google-apps.folder"
  },
  fields:"id,name"
 });

 console.log(
  "Created Google Drive folder:",
  folder.data.name
 );

 return folder.data.id;
}

async function createVideoFolder(videoName){
 const d=await getDrive();
 const parentFolderId=await getUploadFolder();

 const folder=await d.files.create({
  requestBody:{
   name:videoName,
   mimeType:"application/vnd.google-apps.folder",
   parents:[parentFolderId]
  },
  fields:"id,name"
 });

 console.log(
  "Created Google Drive video folder:",
  folder.data.name,
  folder.data.id
 );

 return folder.data.id;
}

async function makePublic(fileId){
 const d=await getDrive();

 try{
  await d.permissions.create({
   fileId,
   requestBody:{
    type:"anyone",
    role:"reader"
   },
   fields:"id"
  });

  console.log(
   "Drive file made public:",
   fileId
  );

 }catch(e){
  console.error(
   "Could not make Drive file public:",
   e.message
  );
 }
}

app.get("/",(req,res)=>{
 res.send(
  "ThoVid upload server is running."
 );
});

app.get("/health",(req,res)=>{
 res.json({
  ok:true,
  service:"ThoVid Google Drive Upload Server"
 });
});

app.get("/auth/status",async(req,res)=>{
 try{
  const auth=await getAuth();

  res.json({
   authenticated:!!auth.credentials?.access_token,
   hasRefreshToken:!!auth.credentials?.refresh_token
  });

 }catch(e){
  console.error(
   "AUTH STATUS ERROR:",
   e
  );

  res.status(500).json({
   authenticated:false,
   error:e.message
  });
 }
});

/* ================================
   UPLOAD VIDEO + THUMBNAIL
================================ */

app.post(
 "/upload",
 upload.fields([
  {
   name:"video",
   maxCount:1
  },
  {
   name:"thumbnail",
   maxCount:1
  }
 ]),
 async(req,res)=>{

  console.log("UPLOAD BODY:",req.body);
  console.log("UPLOAD FILES:",req.files);
  console.log(
   "VIDEO:",
   req.files?.video?.[0]
  );
  console.log(
   "THUMBNAIL:",
   req.files?.thumbnail?.[0]
  );

  let localVideo=null;
  let localThumbnail=null;

  try{
   const videoFile=req.files?.video?.[0];
   const thumbnailFile=req.files?.thumbnail?.[0];

   if(!videoFile){
    return res.status(400).json({
     success:false,
     error:"No video file was uploaded."
    });
   }

   localVideo=videoFile.path;

   if(thumbnailFile){
    localThumbnail=thumbnailFile.path;
   }

   console.log("======================================");
   console.log(
    "Uploading video:",
    videoFile.originalname
   );
   console.log(
    "Video size:",
    videoFile.size,
    "bytes"
   );
   console.log(
    "Video type:",
    videoFile.mimetype
   );

   if(thumbnailFile){
    console.log(
     "Uploading thumbnail:",
     thumbnailFile.originalname
    );
    console.log(
     "Thumbnail size:",
     thumbnailFile.size,
     "bytes"
    );
    console.log(
     "Thumbnail type:",
     thumbnailFile.mimetype
    );
   }else{
    console.log(
     "No thumbnail uploaded."
    );
   }

   console.log("======================================");

   const d=await getDrive();

   const videoName=
    req.body.name||
    videoFile.originalname;

   const folderId=
    await createVideoFolder(videoName);

   /* ================================
      UPLOAD VIDEO TO DRIVE
   ================================= */

   const videoResult=await d.files.create({
    requestBody:{
     name:req.body.name||videoFile.originalname,
     parents:[folderId],
     description:"ThoVid video"
    },
    media:{
     mimeType:videoFile.mimetype,
     body:fs.createReadStream(localVideo)
    },
    fields:"id,name,mimeType,size"
   });

   const fileId=videoResult.data.id;

   if(!fileId)
    throw new Error(
     "Google Drive did not return a video file ID."
    );

   console.log(
    "Google Drive video created:",
    fileId
   );

   await makePublic(fileId);

   /* ================================
      UPLOAD THUMBNAIL TO DRIVE
   ================================= */

   let thumbnailFileId=null;
   let thumbnailDriveUrl=null;
   let thumbnailPreviewUrl=null;

   if(thumbnailFile){
    const thumbnailResult=await d.files.create({
     requestBody:{
      name:
       req.body.thumbnailName||
       thumbnailFile.originalname,
      parents:[folderId],
      description:"ThoVid video thumbnail"
     },
     media:{
      mimeType:thumbnailFile.mimetype,
      body:fs.createReadStream(localThumbnail)
     },
     fields:"id,name,mimeType,size"
    });

    thumbnailFileId=thumbnailResult.data.id;

    if(!thumbnailFileId)
     throw new Error(
      "Google Drive did not return a thumbnail file ID."
     );

    console.log(
     "Google Drive thumbnail created:",
     thumbnailFileId
    );

    await makePublic(thumbnailFileId);

    thumbnailDriveUrl=
     `https://drive.google.com/file/d/${thumbnailFileId}/view`;
   }

   cleanup(localVideo);
   localVideo=null;

   cleanup(localThumbnail);
   localThumbnail=null;

   const forwardedProto=
    req.headers["x-forwarded-proto"];

   const protocol=forwardedProto
    ?String(forwardedProto)
      .split(",")[0]
      .trim()
    :req.protocol;

   const baseUrl=
    `${protocol}://${req.get("host")}`;

   if(thumbnailFileId){
    thumbnailPreviewUrl=
     `${baseUrl}/thumbnail/${encodeURIComponent(thumbnailFileId)}`;
   }

   res.json({
    success:true,

    fileId,

    name:videoResult.data.name,

    mimeType:videoResult.data.mimeType,

    size:
     videoResult.data.size||
     videoFile.size,

    driveUrl:
     `https://drive.google.com/file/d/${fileId}/view`,

    previewUrl:
     `https://drive.google.com/file/d/${fileId}/preview`,

    streamUrl:
     `${baseUrl}/stream/${fileId}`,

    thumbnailFileId,

    thumbnailDriveUrl,

    thumbnailPreviewUrl
   });

   console.log(
    "Upload complete."
   );

  }catch(e){

   console.error("======================================");
   console.error(
    "UPLOAD ERROR:",
    e
   );
   console.error("======================================");

   cleanup(localVideo);
   cleanup(localThumbnail);

   res.status(500).json({
    success:false,
    error:e.message||"Upload failed."
   });
  }
 }
);

/* ================================
   DELETE VIDEO + THUMBNAIL + FOLDER
================================ */

app.delete(
 "/delete/:fileId",
 async(req,res)=>{

  try{
   const fileId=
    String(req.params.fileId||"").trim();

   const thumbnailFileId=
    String(
     req.query.thumbnailFileId||""
    ).trim();

   if(
    !fileId||
    !/^[a-zA-Z0-9_-]+$/.test(fileId)
   ){
    return res.status(400).json({
     success:false,
     error:"Invalid Google Drive video file ID."
    });
   }

   if(
    thumbnailFileId&&
    !/^[a-zA-Z0-9_-]+$/.test(
     thumbnailFileId
    )
   ){
    return res.status(400).json({
     success:false,
     error:"Invalid Google Drive thumbnail file ID."
    });
   }

   console.log("======================================");
   console.log(
    "Deleting Google Drive video:",
    fileId
   );

   if(thumbnailFileId){
    console.log(
     "Deleting Google Drive thumbnail:",
     thumbnailFileId
    );
   }

   console.log("======================================");

   const d=await getDrive();

   let videoDeleted=false;
   let thumbnailDeleted=false;
   let thumbnailAlreadyDeleted=false;
   let folderDeleted=false;

   /* ================================
      FIND VIDEO PARENT FOLDER
   ================================= */

   let parentFolderId=null;

   try{

    const videoMeta=await d.files.get({
     fileId,
     fields:"id,name,parents"
    });

    parentFolderId=
     videoMeta.data.parents?.[0]||null;

    if(parentFolderId){

     console.log(
      "Video parent folder:",
      parentFolderId
     );

    }else{

     console.log(
      "Video has no parent folder."
     );

    }

   }catch(e){

    const status=
     e?.code||
     e?.response?.status;

    if(status===404){

     console.log(
      "Could not find video because it was already deleted."
     );

    }else{

     throw e;

    }
   }

   /* ================================
      DELETE VIDEO
   ================================= */

   try{

    await d.files.delete({
     fileId
    });

    console.log(
     "Google Drive video deleted:",
     fileId
    );

    videoDeleted=true;

   }catch(e){

    const status=
     e?.code||
     e?.response?.status;

    if(status===404){

     console.log(
      "Google Drive video was already deleted:",
      fileId
     );

     videoDeleted=true;

    }else if(status===403){

     console.error(
      "Google Drive permission denied:",
      e.message
     );

     return res.status(403).json({
      success:false,
      error:
       "Google Drive permission denied. The server account cannot delete this video."
     });

    }else{

     throw e;

    }
   }

   /* ================================
      DELETE THUMBNAIL
   ================================= */

   if(thumbnailFileId){

    try{

     await d.files.delete({
      fileId:thumbnailFileId
     });

     console.log(
      "Google Drive thumbnail deleted:",
      thumbnailFileId
     );

     thumbnailDeleted=true;

    }catch(e){

     const status=
      e?.code||
      e?.response?.status;

     if(status===404){

      console.log(
       "Google Drive thumbnail was already deleted:",
       thumbnailFileId
      );

      thumbnailDeleted=true;
      thumbnailAlreadyDeleted=true;

     }else if(status===403){

      console.error(
       "Google Drive thumbnail permission denied:",
       e.message
      );

      return res.status(403).json({
       success:false,
       videoDeleted,
       thumbnailDeleted:false,
       error:
        "Video was deleted, but Google Drive permission was denied for the thumbnail."
      });

     }else{

      throw e;

     }
    }
   }

   /* ================================
      DELETE EMPTY VIDEO FOLDER
   ================================= */

   if(parentFolderId){

    try{

     const folderMeta=await d.files.get({
      fileId:parentFolderId,
      fields:"id,name,mimeType,parents"
     });

     if(
      folderMeta.data.mimeType===
      "application/vnd.google-apps.folder"
     ){

      const children=await d.files.list({
       q:
        `'${parentFolderId}' in parents and trashed=false`,
       spaces:"drive",
       fields:"files(id,name,mimeType)",
       pageSize:100
      });

      const remainingFiles=
       children.data.files||[];

      if(remainingFiles.length===0){

       await d.files.delete({
        fileId:parentFolderId
       });

       console.log(
        "Empty Google Drive video folder deleted:",
        parentFolderId
       );

       folderDeleted=true;

      }else{

       console.log(
        "Video folder was not empty, so it was kept:",
        parentFolderId,
        "Remaining items:",
        remainingFiles.length
       );

      }

     }

    }catch(e){

     const status=
      e?.code||
      e?.response?.status;

     if(status===404){

      console.log(
       "Video folder was already deleted:",
       parentFolderId
      );

      folderDeleted=true;

     }else if(status===403){

      console.error(
       "Could not delete video folder:",
       e.message
      );

     }else{

      console.error(
       "Folder deletion error:",
       e.message
      );

     }
    }
   }

   res.json({
    success:true,
    deleted:true,

    videoDeleted,

    thumbnailDeleted:
     thumbnailFileId
      ?thumbnailDeleted
      :false,

    thumbnailAlreadyDeleted,

    folderDeleted,

    fileId,

    thumbnailFileId:
     thumbnailFileId||null
   });

  }catch(e){

   console.error("======================================");
   console.error(
    "DRIVE DELETE ERROR:",
    e
   );
   console.error("======================================");

   res.status(500).json({
    success:false,
    error:
     e.message||
     "Could not delete Google Drive files."
   });
  }
 }
);

/* ================================
   STREAM THUMBNAIL
================================ */

app.get(
 "/thumbnail/:fileId",
 async(req,res)=>{

  try{

   const fileId=
    String(req.params.fileId||"").trim();

   if(
    !fileId||
    !/^[a-zA-Z0-9_-]+$/.test(fileId)
   ){
    return res.status(400)
     .send("Invalid thumbnail file ID.");
   }

   const d=await getDrive();

   const meta=await d.files.get({
    fileId,
    fields:"id,name,mimeType,size"
   });

   const mimeType=
    meta.data.mimeType||
    "image/jpeg";

   const response=
    await d.files.get(
     {
      fileId,
      alt:"media"
     },
     {
      responseType:"stream"
     }
    );

   res.status(200);

   res.set({
    "Content-Type":mimeType,
    "Cache-Control":
     "public, max-age=3600"
   });

   response.data.on(
    "error",
    err=>{
     console.error(
      "Thumbnail stream error:",
      err.message
     );

     if(!res.headersSent)
      res.status(500).end();
     else
      res.destroy();
    }
   );

   response.data.pipe(res);

  }catch(e){

   console.error(
    "THUMBNAIL ERROR:",
    e.message
   );

   if(!res.headersSent){

    res.status(500)
     .send(
      "Could not load thumbnail: "+
      e.message
     );

   }else{
    res.destroy();
   }
  }
 }
);

/* ================================
   STREAM VIDEO
================================ */

app.get(
 "/stream/:fileId",
 async(req,res)=>{

  try{

   const fileId=
    String(req.params.fileId||"").trim();

   if(
    !fileId||
    !/^[a-zA-Z0-9_-]+$/.test(fileId)
   ){
    return res.status(400)
     .send("Invalid file ID.");
   }

   const d=await getDrive();

   const meta=await d.files.get({
    fileId,
    fields:"id,name,mimeType,size,capabilities"
   });

   const mimeType=
    meta.data.mimeType||
    "video/mp4";

   const size=
    Number(meta.data.size||0);

   if(!size)
    return res.status(404)
     .send("Video size is unavailable.");

   const range=req.headers.range;

   if(range){

    const match=
     range.match(/bytes=(\d*)-(\d*)/);

    if(!match)
     return res.status(416)
      .set(
       "Content-Range",
       `bytes */${size}`
      )
      .end();

    let start=
     match[1]===""
      ?0
      :Number(match[1]);

    let end=
     match[2]===""
      ?size-1
      :Number(match[2]);

    if(
     start>=size||
     end>=size||
     start>end
    ){
     return res.status(416)
      .set(
       "Content-Range",
       `bytes */${size}`
      )
      .end();
    }

    const length=
     end-start+1;

    const response=
     await d.files.get(
      {
       fileId,
       alt:"media"
      },
      {
       responseType:"stream",
       headers:{
        Range:`bytes=${start}-${end}`
       }
      }
     );

    res.status(206);

    res.set({
     "Content-Type":mimeType,
     "Content-Length":String(length),
     "Content-Range":
      `bytes ${start}-${end}/${size}`,
     "Accept-Ranges":"bytes",
     "Cache-Control":
      "public, max-age=3600"
    });

    response.data.on(
     "error",
     err=>{
      console.error(
       "Drive range stream error:",
       err.message
      );

      if(!res.headersSent)
       res.status(500).end();
      else
       res.destroy();
     }
    );

    response.data.pipe(res);
    return;
   }

   const response=
    await d.files.get(
     {
      fileId,
      alt:"media"
     },
     {
      responseType:"stream"
     }
    );

   res.status(200);

   res.set({
    "Content-Type":mimeType,
    "Content-Length":String(size),
    "Accept-Ranges":"bytes",
    "Cache-Control":
     "public, max-age=3600"
   });

   response.data.on(
    "error",
    err=>{
     console.error(
      "Drive stream error:",
      err.message
     );

     if(!res.headersSent)
      res.status(500).end();
     else
      res.destroy();
    }
   );

   response.data.pipe(res);

  }catch(e){

   console.error(
    "STREAM ERROR:",
    e.message
   );

   if(!res.headersSent){

    res.status(500)
     .send(
      "Could not stream video: "+
      e.message
     );

   }else{
    res.destroy();
   }
  }
 }
);

/* ================================
   ERROR HANDLER
================================ */

app.use(
 (err,req,res,next)=>{

  console.error(
   "SERVER ERROR:",
   err
  );

  if(err instanceof multer.MulterError){

   if(err.code==="LIMIT_FILE_SIZE"){

    return res.status(413).json({
     success:false,
     error:
      "The video or thumbnail is too large. Maximum size is 1 GB."
    });
   }

   return res.status(400).json({
    success:false,
    error:err.message
   });
  }

  res.status(500).json({
   success:false,
   error:"Server error."
  });
 }
);

/* ================================
   START SERVER
================================ */

app.listen(
 PORT,
 "0.0.0.0",
 ()=>{

  console.log("");
  console.log("======================================");
  console.log(
   " ThoVid Google Drive Upload Server"
  );
  console.log("======================================");
  console.log(`Port: ${PORT}`);
  console.log(`Health: /health`);
  console.log(`Auth: /auth/status`);
  console.log(`Upload: /upload`);
  console.log(`Delete: /delete/:fileId`);
  console.log(`Thumbnail: /thumbnail/:fileId`);
  console.log(`Stream: /stream/:fileId`);
  console.log(
   `Maximum upload size: 1 GB`
  );
  console.log("");
 }
);
