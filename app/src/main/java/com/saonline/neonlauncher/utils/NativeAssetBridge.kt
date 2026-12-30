package com.saonline.neonlauncher.utils

import android.content.Context
import android.net.Uri
import android.util.Log
import androidx.documentfile.provider.DocumentFile
import com.saonline.neonlauncher.BuildConfig
import com.saonline.neonlauncher.utils.GameAssetManifest.Entry
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.json.JSONException
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.FileOutputStream
import java.io.IOException
import java.io.InputStream
import java.io.UncheckedIOException
import java.net.HttpURLConnection
import java.net.URL
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.StandardCopyOption
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.ZipFile

/** Installs and verifies GTA data from a local folder or configured CDN before making it available to the engine. */
class NativeAssetBridge(private val context: Context) {
    private val storage = File(context.filesDir, "game_assets")
    private val generations = File(storage, "generations")
    private val active = File(storage, "active")
    private val cdnRoot = BuildConfig.CDN_ROOT_URL.trim().trimEnd('/').ifBlank { DEFAULT_CDN_ROOT }
    private val legacyManifestUrl = BuildConfig.LEGACY_MANIFEST_URL.trim()
    private val legacyCacheZipUrl = BuildConfig.LEGACY_CACHE_ZIP_URL.trim()
    private val preferences = PreferencesManager(context)

    fun usesCdn(): Boolean = cdnRoot.isNotBlank() || legacyManifestUrl.isNotBlank()

    fun setSelectedAssetFolder(uri: Uri?) {
        preferences.selectedAssetTreeUri = uri?.toString().orEmpty()
    }

    sealed interface DownloadState {
        data object FetchingManifest : DownloadState
        data class Verifying(val current: Int, val total: Int) : DownloadState
        data class ArchiveProgress(val name: String, val percent: Int) : DownloadState
        data class Syncing(val current: Int, val total: Int, val percent: Int, val fileName: String? = null) : DownloadState
        data class Complete(val fileCount: Int) : DownloadState
        data class Error(val reason: SyncFailure, val detail: String? = null) : DownloadState
    }

    enum class SyncFailure {
        ALREADY_RUNNING, LOCAL_FILES_MISSING, INSUFFICIENT_SPACE, STORAGE_UNAVAILABLE,
        INVALID_MANIFEST, FILE_INVALID, HTTP_ERROR, IO_ERROR
    }

    /** Local developer installs are available only when no CDN is configured. */
    fun findLocalAssetsFolder(): File? {
        // A leftover backup must never override the CDN, including library loading at boot.
        if (usesCdn()) return null
        val candidates = listOfNotNull(
            BuildConfig.DEVICE_ASSETS_PATH.takeIf { it.isNotBlank() }?.let { File(it) },
            context.getExternalFilesDir(null)?.let { File(it, "game_assets") },
            context.getExternalFilesDir(null)?.let { File(it, "gta_assets") },
            File(storage, "local_source"),
            File("/sdcard/Android/data/${context.packageName}/files/game_assets"),
            File("/sdcard/Download/WorldRPG_backup"),
            File("/sdcard/worldrpg_gamefiles"),
            File("/sdcard/mta_assets"),
            File("/sdcard/GTASA")
        )
        return candidates.firstOrNull { dir ->
            try {
                dir.isDirectory && GameAssetManifest.requiredFiles.all { path ->
                    File(dir, path).let { it.isFile && it.length() > 0 }
                }
            } catch (_: SecurityException) {
                false
            }
        }
    }

    /** Fast startup gate. CDN builds never fall back to an external folder or local import. */
    fun getReadyStoragePath(): String? {
        return try {
            val generation = activeGeneration()
            if (generation != null && (cdnRoot.isBlank() || !generation.name.startsWith("local-"))) {
                val entries = installedEntries(generation)
                if (entries != null && entries.all { entry ->
                        val file = assetFile(generation, entry.path)
                        file.isFile && file.length() == entry.size
                    }) return generation.absolutePath
            }
            findLocalAssetsFolder()?.absolutePath
        } catch (error: Exception) {
            Log.w(TAG, "Cannot read installed game assets", error)
            null
        }
    }

    fun syncAssets(): Flow<DownloadState> = channelFlow {
        if (!installationLock.tryLock()) {
            send(DownloadState.Error(SyncFailure.ALREADY_RUNNING))
            return@channelFlow
        }

        try {
            val selectedFolder = selectedAssetFolder()
            if (selectedFolder != null) {
                send(DownloadState.FetchingManifest)
                syncFromTreeUri(selectedFolder) { send(it) }
                return@channelFlow
            }
            // findLocalAssetsFolder is disabled when a CDN is configured.
            val localSource = findLocalAssetsFolder()
            if (localSource != null) {
                send(DownloadState.FetchingManifest)
                syncFromLocalFolder(localSource) { send(it) }
                return@channelFlow
            }

            // Sync the configured CDN into private storage before engine startup.
            if (cdnRoot.isBlank() && legacyManifestUrl.isBlank()) {
                val expectedPath = context.getExternalFilesDir(null)?.let { File(it, "game_assets").absolutePath }
                    ?: BuildConfig.DEVICE_ASSETS_PATH
                send(DownloadState.Error(SyncFailure.LOCAL_FILES_MISSING, expectedPath))
                return@channelFlow
            }

            send(DownloadState.FetchingManifest)
            val manifest = fetchManifest()
            // Reuse a fully installed generation if a previous sync stopped before switching the pointer.
            val current = activeGeneration()?.takeUnless { it.name.startsWith("local-") }
            val currentEntries = current?.let(::installedEntries)
            val matching = if (currentEntries == manifest.entries) current else
                generations.listFiles().orEmpty()
                    .asSequence()
                    .filter { it != current && it.isDirectory && GENERATION.matches(it.name) && !it.name.startsWith("local-") }
                    .sortedByDescending { it.lastModified() }
                    .firstOrNull { installedEntries(it) == manifest.entries }
            val previous = matching ?: current
            if (matching != null && verifyGeneration(matching, manifest.entries) { send(it) }) {
                if (matching != current) activateGeneration(matching)
                send(DownloadState.Complete(manifest.entries.size))
                return@channelFlow
            }

            ensureDirectory(generations)
            val staging = assetFile(storage, "staging-${manifest.generationId}")
            ensureDirectory(staging)
            val partials = List(DOWNLOAD_WORKERS) { assetFile(storage, "asset-download-$it.part") }
            // A previous process may have stopped while a worker was writing.
            assetFile(storage, "asset-download.part").delete()
            partials.forEach { it.delete() }
            val progress = SyncProgress(manifest.entries) { send(it) }
            progress.start()
            val previousByPath = currentEntries?.takeIf { previous == current }?.associateBy(Entry::path)
            // Match the Nexion installer: extract one cache.zip first, then let
            // files.json fill only the assets that are still missing.
            if (legacyCacheZipUrl.isNotBlank() && manifest.directUrls.isNotEmpty()) {
                extractLegacyCacheZip(staging) { send(it) }
            }
            // Start the large archives early so they can overlap other transfers.
            val pending = manifest.entries.sortedByDescending(Entry::size)
            try {
                parallelFiles(pending.size, DOWNLOAD_WORKERS) { worker, index ->
                    val entry = pending[index]
                    val target = assetFile(staging, entry.path)
                    if (matches(target, entry)) {
                        progress.advance(entry.size, finished = true, fileName = entry.path)
                        return@parallelFiles
                    }
                    ensureDirectory(target.parentFile ?: staging)
                    if (staging.usableSpace < entry.size) {
                        throw SyncException(SyncFailure.INSUFFICIENT_SPACE, "Not enough free space for game assets.")
                    }
                    val partial = partials[worker]
                    val old = previous?.takeIf { previousByPath == null || previousByPath[entry.path] == entry }
                        ?.let { assetFile(it, entry.path) }
                    var reported = 0L
                    if (!copyMatchingAsset(old, partial, entry)) {
                        val path = entry.path.split('/').joinToString("/") { Uri.encode(it) }
                        val url = URL(manifest.directUrls[entry.path]
                            ?: "$cdnRoot/${manifest.sourceRevision}/$CONTENT_DIR/$path")
                        val connection = open(url)
                        try {
                            connection.inputStream.use { input ->
                                copyVerified(input, partial, entry) { total ->
                                    progress.advance(total - reported, fileName = entry.path)
                                    reported = total
                                }
                            }
                        } finally {
                            connection.disconnect()
                        }
                    }
                    atomicMove(partial, target)
                    progress.advance(entry.size - reported, finished = true, fileName = entry.path)
                }

                currentCoroutineContext().ensureActive()
                val installed = File(generations, "${manifest.generationId}-${UUID.randomUUID()}")
                writeSynced(File(staging, GameAssetManifest.FILE_NAME), manifest.json)
                currentCoroutineContext().ensureActive()
                atomicMove(staging, installed)
                activateGeneration(installed)
            } finally {
                partials.forEach { it.delete() }
            }
            send(DownloadState.Complete(manifest.entries.size))
        } catch (error: IOException) {
            Log.w(TAG, "Game asset sync failed", error)
            send(when (error) {
                is SyncException -> DownloadState.Error(error.reason, error.detail)
                is AssetContentsException -> DownloadState.Error(SyncFailure.FILE_INVALID, error.path)
                else -> DownloadState.Error(SyncFailure.IO_ERROR)
            })
        } catch (error: SecurityException) {
            Log.w(TAG, "Cannot access game asset storage", error)
            send(DownloadState.Error(SyncFailure.STORAGE_UNAVAILABLE))
        } catch (error: JSONException) {
            Log.w(TAG, "Invalid game asset manifest", error)
            send(DownloadState.Error(SyncFailure.INVALID_MANIFEST))
        } finally {
            installationLock.unlock()
        }
    }.flowOn(Dispatchers.IO)

    private suspend fun verifyGeneration(
        directory: File,
        entries: List<Entry>,
        emitState: suspend (DownloadState) -> Unit
    ): Boolean {
        val mismatch = AtomicBoolean()
        val progressLock = Mutex()
        var checked = 0
        emitState(DownloadState.Verifying(0, entries.size))
        parallelFiles(entries.size, DISK_WORKERS) { _, index ->
            if (mismatch.get()) return@parallelFiles
            val entry = entries[index]
            if (!matches(assetFile(directory, entry.path), entry)) mismatch.set(true)
            progressLock.withLock { emitState(DownloadState.Verifying(++checked, entries.size)) }
        }
        return !mismatch.get()
    }

    private suspend fun copyMatchingAsset(source: File?, partial: File, entry: Entry): Boolean {
        if (source == null || !source.isFile || source.length() != entry.size) return false
        return try {
            source.inputStream().use { copyVerified(it, partial, entry) }
            true
        } catch (_: AssetContentsException) {
            partial.delete()
            false
        }
    }

    /** Downloads and safely extracts the Nexion cache archive. Failure falls back to files.json. */
    private suspend fun extractLegacyCacheZip(staging: File, emitState: suspend (DownloadState) -> Unit) {
        val archive = assetFile(storage, "legacy-cache.zip")
        val partial = assetFile(storage, "legacy-cache.zip.part")
        try {
            if (!archive.isFile || archive.length() == 0L) {
                partial.delete()
                val connection = open(URL(legacyCacheZipUrl))
                try {
                    val total = connection.contentLengthLong
                    var downloaded = 0L
                    val buffer = ByteArray(BUFFER_SIZE)
                    connection.inputStream.use { input ->
                        FileOutputStream(partial).use { output ->
                            while (true) {
                                currentCoroutineContext().ensureActive()
                                val count = input.read(buffer)
                                if (count < 0) break
                                output.write(buffer, 0, count)
                                downloaded += count
                                val percent = if (total > 0) (downloaded * 100L / total).toInt().coerceAtMost(99) else 0
                                emitState(DownloadState.ArchiveProgress("cache.zip", percent))
                            }
                        }
                    }
                } finally {
                    connection.disconnect()
                }
                if (!partial.isFile || partial.length() == 0L) throw IOException("Empty cache.zip download.")
                atomicMove(partial, archive)
            }

            val root = staging.canonicalFile
            emitState(DownloadState.ArchiveProgress("Extraindo cache.zip", 0))
            ZipFile(archive).use { zip ->
                val entries = zip.entries()
                var extracted = 0
                val allEntries = zip.size().coerceAtLeast(1)
                while (entries.hasMoreElements()) {
                    currentCoroutineContext().ensureActive()
                    val entry = entries.nextElement()
                    if (entry.isDirectory) continue
                    var path = entry.name.replace('\\', '/')
                    while (path.startsWith("./")) path = path.substring(2)
                    if (path.startsWith("downloand/", ignoreCase = true)) path = path.substring(10)
                    if (path.isBlank() || path.substringAfterLast('/') == ".htaccess") continue
                    val target = assetFile(root, path)
                    ensureDirectory(target.parentFile ?: root)
                    zip.getInputStream(entry).use { input ->
                        FileOutputStream(target).use { output -> input.copyTo(output, BUFFER_SIZE) }
                    }
                    extracted++
                    emitState(DownloadState.ArchiveProgress("Extraindo cache.zip", (extracted * 100 / allEntries).coerceAtMost(99)))
                }
            }
            emitState(DownloadState.ArchiveProgress("Extraindo cache.zip", 100))
        } catch (error: Exception) {
            partial.delete()
            Log.w(TAG, "Nexion cache.zip unavailable; continuing with files.json", error)
        }
    }

    private suspend fun syncFromLocalFolder(
        sourceDir: File,
        emitState: suspend (DownloadState) -> Unit
    ) {
        val sourceRoot = sourceDir.canonicalFile
        val files = localEntries(sourceRoot)
        ensureDirectory(generations)
        val installed = File(generations, "local-${UUID.randomUUID()}")
        val staging = assetFile(storage, "staging-${installed.name}")
        ensureDirectory(staging)
        try {
            val progress = SyncProgress(files, emitState)
            val verified = arrayOfNulls<Entry>(files.size)
            progress.start()
            parallelFiles(files.size, DISK_WORKERS) { _, index ->
                val entry = files[index]
                val source = assetFile(sourceRoot, entry.path)
                val target = assetFile(staging, entry.path)
                ensureDirectory(target.parentFile ?: staging)
                var reported = 0L
                val sha = source.inputStream().use { input ->
                    copyVerified(input, target, entry) { total ->
                        progress.advance(total - reported)
                        reported = total
                    }
                }
                verified[index] = entry.copy(sha256 = sha)
                progress.advance(entry.size - reported, finished = true)
            }
            writeSynced(File(staging, GameAssetManifest.FILE_NAME), GameAssetManifest.encode(verified.map { checkNotNull(it) }))
            currentCoroutineContext().ensureActive()
            atomicMove(staging, installed)
            activateGeneration(installed)
        } finally {
            staging.deleteRecursively()
        }
        emitState(DownloadState.Complete(files.size))
    }

    private data class TreeEntry(val document: DocumentFile, val entry: Entry)

    private suspend fun syncFromTreeUri(
        treeUri: Uri,
        emitState: suspend (DownloadState) -> Unit
    ) {
        val root = DocumentFile.fromTreeUri(context, treeUri)
            ?: throw SyncException(SyncFailure.STORAGE_UNAVAILABLE, "Cannot open the selected game folder.")
        val files = mutableListOf<TreeEntry>()
        collectTreeEntries(root, "", files)
        val entries = files.map { it.entry }
        GameAssetManifest.validate(entries, local = true)
        ensureDirectory(generations)
        val installed = File(generations, "local-${UUID.randomUUID()}")
        val staging = assetFile(storage, "staging-${installed.name}")
        ensureDirectory(staging)
        try {
            val progress = SyncProgress(entries, emitState)
            progress.start()
            parallelFiles(files.size, DISK_WORKERS) { _, index ->
                val source = files[index]
                val target = assetFile(staging, source.entry.path)
                ensureDirectory(target.parentFile ?: staging)
                var reported = 0L
                val input = context.contentResolver.openInputStream(source.document.uri)
                    ?: throw IOException("Cannot read ${source.entry.path}.")
                input.use {
                    copyVerified(it, target, source.entry) { total ->
                        progress.advance(total - reported)
                        reported = total
                    }
                }
                progress.advance(source.entry.size - reported, finished = true)
            }
            writeSynced(File(staging, GameAssetManifest.FILE_NAME), GameAssetManifest.encode(entries))
            currentCoroutineContext().ensureActive()
            atomicMove(staging, installed)
            activateGeneration(installed)
        } finally {
            staging.deleteRecursively()
        }
        emitState(DownloadState.Complete(entries.size))
    }

    private fun collectTreeEntries(
        directory: DocumentFile,
        prefix: String,
        output: MutableList<TreeEntry>
    ) {
        for (child in directory.listFiles()) {
            val name = child.name?.takeIf { it.isNotBlank() }
                ?: throw IOException("Selected folder contains an unnamed item.")
            val path = if (prefix.isEmpty()) name else "$prefix/$name"
            if (child.isDirectory) {
                collectTreeEntries(child, path, output)
            } else if (child.isFile) {
                if (output.size >= GameAssetManifest.MAX_FILES) throw IOException("Too many local game asset files.")
                val size = child.length()
                output += TreeEntry(child, Entry(path, size, ""))
            }
        }
    }

    private fun selectedAssetFolder(): Uri? =
        preferences.selectedAssetTreeUri.takeIf { it.isNotBlank() }?.let(Uri::parse)

    private suspend fun localEntries(sourceDir: File): List<Entry> {
        val root = sourceDir.toPath()
        val files = mutableListOf<Entry>()
        try {
            // Files.walk does not follow symbolic links unless FOLLOW_LINKS is requested.
            Files.walk(root).use { paths ->
                val iterator = paths.iterator()
                while (iterator.hasNext()) {
                    currentCoroutineContext().ensureActive()
                    val path = iterator.next()
                    if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) continue
                    val relative = root.relativize(path).toString()
                    if (relative == GameAssetManifest.FILE_NAME) continue
                    if (files.size == GameAssetManifest.MAX_FILES) throw IOException("Too many local game asset files.")
                    files.add(Entry(relative, Files.size(path), ""))
                }
            }
        } catch (error: UncheckedIOException) {
            throw IOException("Cannot read local game assets.", error.cause)
        }
        GameAssetManifest.validate(files, local = true)
        return files
    }

    private suspend fun fetchManifest(): GameAssetManifest.Remote {
        val legacy = legacyManifestUrl.isNotBlank()
        val manifestUrl = if (legacy) legacyManifestUrl else "$cdnRoot/main/${GameAssetManifest.FILE_NAME}"
        val connection = open(URL(manifestUrl))
        try {
            val json = connection.inputStream.use { input ->
                val output = ByteArrayOutputStream()
                val buffer = ByteArray(BUFFER_SIZE)
                while (true) {
                    currentCoroutineContext().ensureActive()
                    val count = input.read(buffer)
                    if (count < 0) break
                    if (output.size() + count > GameAssetManifest.MAX_BYTES) {
                        throw SyncException(SyncFailure.INVALID_MANIFEST, "Game asset manifest is too large.")
                    }
                    output.write(buffer, 0, count)
                }
                output.toString(Charsets.UTF_8.name())
            }
            return try {
                if (legacy) GameAssetManifest.parseLegacyRemote(json)
                else GameAssetManifest.parseRemote(connection.getHeaderField("X-Repo-Commit"), json)
            } catch (error: IOException) {
                throw SyncException(SyncFailure.INVALID_MANIFEST, "Invalid game asset manifest.", cause = error)
            }
        } finally {
            connection.disconnect()
        }
    }

    private fun installedEntries(directory: File): List<Entry>? {
        return try {
            val file = assetFile(directory, GameAssetManifest.FILE_NAME)
            if (file.length() !in 1..GameAssetManifest.MAX_BYTES.toLong()) return null
            val json = file.readText()
            try {
                GameAssetManifest.parse(json, local = directory.name.startsWith("local-"))
            } catch (_: IOException) {
                GameAssetManifest.parseLegacyRemote(json).entries
            }
        } catch (_: IOException) {
            null
        } catch (_: JSONException) {
            null
        }
    }

    private fun activeGeneration(): File? {
        if (!active.isFile || active.length() !in 1..128) return null
        val name = active.readText()
        if (!GENERATION.matches(name)) return null
        val directory = assetFile(generations, name)
        return directory.takeIf { it.isDirectory && File(it, GameAssetManifest.FILE_NAME).isFile }
    }

    private fun assetFile(root: File, path: String): File {
        val file = File(root.canonicalFile, path)
        if (file.canonicalFile != file) throw IOException("Unsafe game asset path.")
        return file
    }

    private fun ensureDirectory(directory: File) {
        if (!directory.isDirectory && !directory.mkdirs() && !directory.isDirectory) {
            throw SyncException(SyncFailure.STORAGE_UNAVAILABLE, "Cannot create game asset storage.")
        }
    }

    private fun writeSynced(file: File, contents: String) {
        FileOutputStream(file).use { output ->
            output.write(contents.toByteArray(Charsets.UTF_8))
            output.fd.sync()
        }
    }

    private fun activateGeneration(directory: File) {
        val partial = assetFile(storage, "asset-activation.part")
        try {
            writeSynced(partial, directory.name)
            atomicMove(partial, active)
        } finally {
            partial.delete()
        }
    }

    private fun atomicMove(from: File, to: File) {
        Files.move(from.toPath(), to.toPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
    }

    private suspend fun matches(file: File, entry: Entry): Boolean {
        if (!file.isFile || file.length() != entry.size) return false
        if (entry.sha256.isEmpty()) return true
        val digest = MessageDigest.getInstance("SHA-256")
        val buffer = ByteArray(BUFFER_SIZE)
        file.inputStream().use { input ->
            while (true) {
                currentCoroutineContext().ensureActive()
                val count = input.read(buffer)
                if (count < 0) break
                digest.update(buffer, 0, count)
            }
        }
        return digest.hexDigest() == entry.sha256
    }

    private class SyncException(
        val reason: SyncFailure,
        message: String,
        val detail: String? = null,
        cause: Throwable? = null
    ) : IOException(message, cause)

    private class AssetContentsException(val path: String, message: String) : IOException(message)

    private suspend fun copyVerified(
        input: InputStream,
        partial: File,
        entry: Entry,
        progress: (suspend (Long) -> Unit)? = null
    ): String {
        val digest = MessageDigest.getInstance("SHA-256")
        val buffer = ByteArray(BUFFER_SIZE)
        var total = 0L
        var reported = 0L
        val reportEvery = maxOf(1L, entry.size / 100)
        return FileOutputStream(partial).use { output ->
            while (true) {
                currentCoroutineContext().ensureActive()
                val count = input.read(buffer)
                if (count < 0) break
                total += count
                if (total > entry.size) throw AssetContentsException(entry.path, "Unexpected size for ${entry.path}.")
                digest.update(buffer, 0, count)
                output.write(buffer, 0, count)
                if (progress != null && total - reported >= reportEvery) {
                    progress(total)
                    reported = total
                }
            }
            val sha = digest.hexDigest()
            if (total != entry.size || (entry.sha256.isNotEmpty() && sha != entry.sha256)) {
                throw AssetContentsException(entry.path, "Integrity check failed for ${entry.path}.")
            }
            output.fd.sync()
            sha
        }
    }

    private suspend fun parallelFiles(
        count: Int,
        workers: Int,
        process: suspend (worker: Int, index: Int) -> Unit
    ) = coroutineScope {
        val next = AtomicInteger()
        repeat(minOf(count, workers)) { worker ->
            launch {
                while (true) {
                    ensureActive()
                    val index = next.getAndIncrement()
                    if (index >= count) break
                    process(worker, index)
                }
            }
        }
    }

    private class SyncProgress(entries: List<Entry>, private val emitState: suspend (DownloadState) -> Unit) {
        private val totalBytes = entries.sumOf(Entry::size)
        private val totalFiles = entries.size
        private val mutex = Mutex()
        private var bytes = 0L
        private var files = 0
        private var percent = 0

        suspend fun start() = emitState(DownloadState.Syncing(0, totalFiles, 0))

        suspend fun advance(delta: Long, finished: Boolean = false, fileName: String? = null) = mutex.withLock {
            bytes += delta
            if (finished) ++files
            val nextPercent = if (files == totalFiles) 100 else (100L * bytes / totalBytes).toInt().coerceAtMost(99)
            if (nextPercent != percent || finished) {
                percent = nextPercent
                emitState(DownloadState.Syncing(files, totalFiles, percent, fileName))
            }
        }
    }

    private fun open(url: URL): HttpURLConnection {
        var endpoint = url
        repeat(6) {
            if (endpoint.protocol != "https" && endpoint.protocol != "http") {
                throw IOException("Game asset URLs must use HTTP or HTTPS.")
            }
            val connection = (endpoint.openConnection() as HttpURLConnection).apply {
                instanceFollowRedirects = false
                connectTimeout = 15_000
                readTimeout = 30_000
            }
            var keepOpen = false
            try {
                val status = connection.responseCode
                if (status == HttpURLConnection.HTTP_OK) {
                    keepOpen = true
                    return connection
                }
                if (status !in REDIRECTS) {
                    throw SyncException(SyncFailure.HTTP_ERROR, "Game assets CDN returned HTTP $status.", status.toString())
                }
                val location = connection.getHeaderField("Location")
                    ?: throw IOException("Missing game asset redirect.")
                val next = URL(endpoint, location)
                if (endpoint.protocol == "https" && next.protocol != "https") {
                    throw IOException("Game assets CDN redirected HTTPS to an insecure URL.")
                }
                endpoint = next
            } finally {
                if (!keepOpen) connection.disconnect()
            }
        }
        throw IOException("Too many game asset redirects.")
    }

    private companion object {
        const val TAG = "NativeAssetBridge"
        const val DEFAULT_CDN_ROOT = ""
        const val CONTENT_DIR = "game_files_android_mta"
        const val BUFFER_SIZE = 64 * 1024
        const val DOWNLOAD_WORKERS = 4
        const val DISK_WORKERS = 2
        val GENERATION = Regex("([0-9a-f]{40}|local)-[0-9a-f-]{36}")
        val REDIRECTS = setOf(301, 302, 303, 307, 308)
        val installationLock = Mutex()
    }
}
