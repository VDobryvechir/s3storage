# S3 client

Copies a file, or a folder with everything in it, to or from an S3 server. Can also execute commands there.

```
pip install -r requirements.txt
copy .env.example .env        # then set the address and credentials

python client.py upload   photo.jpg    my-bucket/pictures/     # -> pictures/photo.jpg
python client.py upload   photo.jpg    my-bucket/cover.jpg     # -> cover.jpg
python client.py upload   C:\photos    my-bucket/photos        # folder

python client.py download my-bucket/cover.jpg                  # -> .\cover.jpg
python client.py download my-bucket/photos                     # -> .\photos
python client.py download my-bucket/photos  D:\restore         # contents go into D:\restore
python client.py download my-bucket                            # whole bucket -> .\my-bucket

python client.py exec     C:\work "dir /s"                       # execute a command on the server
python client.py exec     C:\work "backup.cmd &"                # start it in background
```

- For folders, the *contents* of the source go into the destination you name. Repeating a command overwrites
  files with the same name; nothing is ever deleted.
- A missing bucket is created on upload.
- Large files are sent in parts and in parallel, with retries. `--workers N` sets how many files are copied at once.
- Empty folders are kept. Links to folders are skipped; links to files are uploaded as the file they point to.
- If some files fail, the rest are still copied, the failures are listed, and the exit code is 1.
- `exec` needs `S3_EXEC_TOKEN` in both `.env` files. It shows output as it arrives, passes on what you type or
  pipe in, and exits with the exit code of the command. Ctrl+C ends the remote program. A relative folder is
  relative to the server's `S3_ROOT`.
- If a file and a folder have the same name on the server, add `/` to get the folder.

Tests (they start the server from `../server`): `pip install pytest`, then `python -m pytest`.
