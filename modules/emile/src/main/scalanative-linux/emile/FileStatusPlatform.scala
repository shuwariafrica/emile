/*
 * Copyright 2025, 2026 Ali Rashid
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package emile

// What this platform reads out of a stat record's mode word beyond the file type, exported into
// FileStatus. The POSIX mode bits live here for the same reason the FS calls that set them do:
// their absence elsewhere is static, not a runtime failure.
private[emile] object FileStatusPlatform:

  extension (status: FileStatus)
    /** The permission bits of `mode` - the same vocabulary [[FS$ FS]].chmod takes, so a mode read
      * back from a `stat` compares against the value that set it.
      */
    def permissions: Permissions = Permissions.trusted((status.mode & 0xfffL).toInt)
