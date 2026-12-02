---
name: resurrector-custom-messages
description: Fix "undecodable_topics" errors from Resurrector's bag tools. A ROS 2 bag can carry topics with custom message types the tools can't read without their .msg definitions. This finds the definitions in the user's workspace (or asks for them), loads them with load_definitions, and retries; if none exist, it continues with the health check and says which topics couldn't be read.
metadata:
  resurrector-version: "0.10.0"
---

# Load custom message definitions

Use this when a Resurrector tool returns `{"error": {"code": "undecodable_topics", ...}}`.
The error lists each topic, its message type, and why it can't be decoded.

## Steps

1. **Look in the workspace for the definitions.** They live at
   `<package>/msg/<Type>.msg`. For a type `acme_msgs/msg/Gizmo`, search for
   `acme_msgs/msg/Gizmo.msg` under the user's workspace. Likely places:
   `src/` in a ROS workspace, or `install/*/share/*/msg` after a build.
2. **If you find them**, call `load_definitions(path)` with the folder that
   contains the package, for example `~/ros2_ws/src`
   (`resurrector tool load_definitions --path ~/ros2_ws/src`). It returns
   the types it loaded.
3. **If you can't find them**, ask the user for the folder. Don't guess
   field layouts.
4. **Retry** the call that failed.
5. **If no definitions exist**, continue with `health_check`, which works
   without decoding. For `export` and `sync_topics`, pass
   `skip_undecodable=true` and tell the user which topics were left out.

## Rules

- **`.msg` files only.** `load_definitions` refuses Python decoder files
  because they run code. If the user has a Python decoder, they start the
  server with `--decoders <file.py>` themselves.
- **Loading persists.** Loaded folders are remembered for later calls and
  other agent processes, so this is needed once per workspace.
