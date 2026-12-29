package com.streamingcommunity.downloader.core.network

import com.streamingcommunity.downloader.core.model.AnimeVideoVariant
import com.streamingcommunity.downloader.core.model.AvailableTracks
import com.streamingcommunity.downloader.core.model.EpisodeInfo
import com.streamingcommunity.downloader.core.model.MediaSource
import com.streamingcommunity.downloader.core.model.MediaTitle
import com.streamingcommunity.downloader.core.model.MissingAudioTrackException
import com.streamingcommunity.downloader.core.model.Shelf
import com.streamingcommunity.downloader.core.model.StreamSource
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.doubleOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.Request
import java.util.concurrent.ConcurrentHashMap

object AnimeUnityClient {

    const val DEFAULT_HOST = "animeunity.cx"
    private const val MAX_RESULTS = 60
    private const val SHELF_CAP = 30
    private const val MAX_EPISODE_PAGES = 60
    private const val SHELF_TTL_MS = 15 * 60 * 1000L

    val TYPES = setOf("movie", "tv", "ova", "ona", "special", "tv_short")

    private val STATUS_LABELS = mapOf(
        "ongoing" to "In corso",
        "completed" to "Terminato",
        "upcoming" to "In arrivo",
        "dropped" to "Interrotto"
    )

    private val SEASON_LABELS = mapOf(
        "winter" to "Inverno",
        "spring" to "Primavera",
        "summer" to "Estate",
        "fall" to "Autunno"
    )

    private val ID_RE = Regex("""^\s*(\d+)""")
    private val LOCATION_ID_RE = Regex("""/anime/(\d+)(?:-|/|$)""")

    private val json = Json { ignoreUnknownKeys = true; isLenient = true }
    private val shelfCache = ConcurrentHashMap<String, Pair<Long, List<Shelf>>>()
    private val movedIds = ConcurrentHashMap<Int, Int>()

    private val noRedirectClient by lazy {
        HttpClientProvider.sharedClient.newBuilder()
            .followRedirects(false)
            .followSslRedirects(false)
            .build()
    }

    fun clearCaches() {
        shelfCache.clear()
        movedIds.clear()
    }

    fun forgetCsrf() {
        clearCaches()
    }

    private fun cleanHost(host: String): String = host.trim().ifBlank { DEFAULT_HOST }

    fun parseId(animeId: String): Int {
        val m = ID_RE.find(animeId)
            ?: throw IllegalArgumentException("ID AnimeUnity non valido: $animeId")
        return m.groupValues[1].toInt()
    }

    fun titlePath(animeId: String): String {
        val raw = animeId.trim()
        return if ("-" in raw) "/anime/$raw" else "/anime/${parseId(raw)}-x"
    }

    private fun buildUrl(host: String, path: String, params: Map<String, String> = emptyMap()): String {
        val base = "https://${cleanHost(host)}$path"
        if (params.isEmpty()) return base
        val builder = base.toHttpUrl().newBuilder()
        for ((k, v) in params) {
            builder.addQueryParameter(k, v)
        }
        return builder.build().toString()
    }

    private fun fetchProps(
        host: String,
        path: String,
        params: Map<String, String> = emptyMap()
    ): JsonObject {
        val url = buildUrl(host, path, params)
        val headers = mapOf(
            "User-Agent" to HttpClientProvider.randomUserAgent(),
            "Accept" to "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language" to "it-IT,it;q=0.9,en;q=0.8"
        )
        HttpClientProvider.executeGet(url, headers).use { resp ->
            if (resp.code == 404) {
                throw NoSuchElementException("AnimeUnity: $path non trovato (HTTP 404)")
            }
            if (!resp.isSuccessful) {
                throw RuntimeException("AnimeUnity: HTTP ${resp.code} su $path")
            }
            val html = resp.body?.string().orEmpty()
            val payload = try {
                StreamingCommunityClient.parseDataPage(html)
            } catch (e: Exception) {
                throw RuntimeException("AnimeUnity: $path non contiene i dati Inertia attesi")
            }
            return payload["props"]?.jsonObject ?: JsonObject(emptyMap())
        }
    }

    fun resolveId(animeId: String, host: String = DEFAULT_HOST): Int {
        val num = parseId(animeId)
        movedIds[num]?.let { return it }

        val url = buildUrl(host, titlePath(animeId))
        val req = Request.Builder()
            .url(url)
            .header("User-Agent", HttpClientProvider.randomUserAgent())
            .get()
            .build()

        var target = num
        noRedirectClient.newCall(req).execute().use { resp ->
            when (resp.code) {
                301, 302, 307, 308 -> {
                    val loc = resp.header("Location").orEmpty()
                    val m = LOCATION_ID_RE.find(loc)
                    if (m != null) {
                        target = m.groupValues[1].toIntOrNull() ?: num
                    }
                }
                404 -> throw NoSuchElementException("Anime $animeId non più presente su AnimeUnity")
            }
        }
        movedIds[num] = target
        return target
    }

    private fun extractNames(value: JsonElement?): List<String> {
        if (value == null) return emptyList()
        val arr: JsonArray = when (value) {
            is JsonArray -> value
            is JsonPrimitive -> {
                val raw = value.contentOrNull ?: return emptyList()
                runCatching { json.parseToJsonElement(raw) as? JsonArray }.getOrNull() ?: return emptyList()
            }
            else -> return emptyList()
        }
        val names = mutableListOf<String>()
        for (el in arr) {
            val name = when (el) {
                is JsonObject -> el["name"]?.jsonPrimitive?.contentOrNull
                is JsonPrimitive -> el.contentOrNull
                else -> null
            }?.trim()
            if (!name.isNullOrEmpty() && name !in names) {
                names.add(name)
            }
        }
        return names
    }

    fun titleLanguages(raw: JsonObject): List<String> {
        val langs = mutableListOf<String>()
        val variants = raw["variants"] as? JsonArray ?: return langs
        for (el in variants) {
            val v = el as? JsonObject ?: continue
            val lang = v["language"]?.jsonPrimitive?.contentOrNull?.trim()?.lowercase().orEmpty()
            if (lang.isNotEmpty() && lang !in langs) {
                langs.add(lang)
            }
        }
        return langs
    }

    fun normalizeTitle(raw: JsonObject): MediaTitle? {
        val titleStr = (
            raw["title"]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }
                ?: raw["title_it"]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }
                ?: raw["title_eng"]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }
                ?: raw["title_ja"]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }
                ?: raw["name"]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }
            )?.trim() ?: return null

        val idPrim = raw["id"] as? JsonPrimitive ?: return null
        val idNum = idPrim.intOrNull ?: idPrim.contentOrNull?.toIntOrNull() ?: return null
        val slug = raw["slug"]?.jsonPrimitive?.contentOrNull.orEmpty()
        val fullId = if (slug.isNotEmpty()) "$idNum-$slug" else idNum.toString()

        val imagesObj = raw["images"] as? JsonObject
        val poster = imagesObj?.get("poster")?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }
            ?: imagesObj?.get("cover")?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }
            ?: raw["imageurl"]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }
            ?: raw["cover"]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }
            ?: raw["poster"]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }
            ?: raw["image"]?.jsonPrimitive?.contentOrNull
        val backdrop = imagesObj?.get("banner")?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }
            ?: imagesObj?.get("cover")?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }
            ?: poster

        val languages = titleLanguages(raw)
        val dubPrim = raw["dub"] as? JsonPrimitive
        val legacyDubbed = dubPrim?.booleanOrNull
            ?: (dubPrim?.intOrNull != null && dubPrim.intOrNull != 0)
            ?: (dubPrim?.contentOrNull == "1" || dubPrim?.contentOrNull.equals("true", ignoreCase = true))
        val dubbed = if (languages.isNotEmpty()) "ita" in languages else legacyDubbed

        val variantCounts = (raw["variants"] as? JsonArray)
            ?.mapNotNull { (it as? JsonObject)?.get("episodes_count")?.jsonPrimitive?.intOrNull }
            .orEmpty()
        val epsCount = variantCounts.maxOrNull()
            ?: raw["total_episodes"]?.jsonPrimitive?.intOrNull
            ?: raw["episodes_count"]?.jsonPrimitive?.intOrNull
            ?: raw["episodes_count"]?.jsonPrimitive?.contentOrNull?.toIntOrNull()
            ?: 0

        val yearStr = raw["year"]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }
            ?: raw["date"]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }

        val rawStatus = raw["default_status"]?.jsonPrimitive?.contentOrNull
            ?: raw["status"]?.jsonPrimitive?.contentOrNull
            ?: ""
        val statusLabel = STATUS_LABELS[rawStatus.lowercase()] ?: rawStatus

        val rawSeason = raw["season"]?.jsonPrimitive?.contentOrNull.orEmpty()
        val seasonLabel = SEASON_LABELS[rawSeason.lowercase()] ?: rawSeason

        val studioNames = extractNames(raw["studios"]).joinToString(", ")
            .ifBlank { raw["studio"]?.jsonPrimitive?.contentOrNull.orEmpty() }

        val original = raw["title_ja"]?.jsonPrimitive?.contentOrNull?.trim()
            ?.takeIf { it.isNotEmpty() && it != titleStr }
            ?: raw["title"]?.jsonPrimitive?.contentOrNull?.trim()
                ?.takeIf { it.isNotEmpty() && it != titleStr }
            ?: ""

        return MediaTitle(
            id = fullId,
            numericId = idNum,
            name = titleStr,
            type = "anime",
            mediaType = raw["type"]?.jsonPrimitive?.contentOrNull?.lowercase().orEmpty(),
            slug = slug,
            score = raw["score"]?.jsonPrimitive?.doubleOrNull
                ?: raw["score"]?.jsonPrimitive?.contentOrNull?.toDoubleOrNull(),
            releaseDate = yearStr,
            episodesCount = epsCount,
            poster = poster?.takeIf { it.isNotBlank() },
            backdrop = backdrop?.takeIf { it.isNotBlank() },
            plot = raw["plot"]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() },
            genres = extractNames(raw["genres"]),
            languages = languages,
            dubbed = dubbed,
            studio = studioNames,
            status = statusLabel,
            season = seasonLabel,
            originalName = original,
            source = MediaSource.ANIME_UNITY
        )
    }

    private fun normalizeTitles(arr: JsonArray?, cap: Int = MAX_RESULTS): List<MediaTitle> {
        if (arr == null) return emptyList()
        val results = mutableListOf<MediaTitle>()
        val seen = mutableSetOf<String>()
        for (el in arr) {
            val obj = el as? JsonObject ?: continue
            val item = normalizeTitle(obj) ?: continue
            if (item.id !in seen) {
                seen.add(item.id)
                results.add(item)
                if (results.size >= cap) break
            }
        }
        return results
    }

    suspend fun search(
        query: String,
        host: String = DEFAULT_HOST,
        page: Int = 1,
        mediaType: String? = null,
        dubbed: Boolean = false
    ): List<MediaTitle> = withContext(Dispatchers.IO) {
        val params = mutableMapOf(
            "query" to query,
            "page" to page.coerceAtLeast(1).toString()
        )
        if (!mediaType.isNullOrBlank()) {
            val kind = mediaType.trim().lowercase()
            if (kind !in TYPES) {
                throw IllegalArgumentException("Tipo AnimeUnity non valido: $mediaType")
            }
            params["type"] = kind
        }
        if (dubbed) {
            params["language"] = "ita"
        }

        val props = fetchProps(host, "/archive", params)
        val animesEl = props["animes"]
        val dataArr = when (animesEl) {
            is JsonObject -> animesEl["data"] as? JsonArray
            is JsonArray -> animesEl
            else -> null
        }
        normalizeTitles(dataArr, MAX_RESULTS)
    }

    suspend fun getHomeShelves(host: String = DEFAULT_HOST): List<Shelf> = withContext(Dispatchers.IO) {
        val targetHost = cleanHost(host)
        val now = System.currentTimeMillis()
        shelfCache[targetHost]?.let { (exp, cached) ->
            if (exp > now) return@withContext cached
        }

        val shelves = try {
            val props = fetchProps(targetHost, "/")

            val latestRows = (props["latestEpisodes"] as? JsonObject)?.get("data") as? JsonArray
            val latestAnimes = JsonArray(
                latestRows?.mapNotNull { row ->
                    ((row as? JsonObject)?.get("episode") as? JsonObject)?.get("anime")
                }.orEmpty()
            )
            val carousel = props["carouselAnimes"] as? JsonArray
            val topWeek = (props["topAnimes"] as? JsonObject)?.get("week") as? JsonArray
            val latestAdded = props["latestAnimes"] as? JsonArray
            val upcoming = props["upcomingAnimes"] as? JsonArray

            val result = mutableListOf<Shelf>()
            val candidates = listOf(
                Triple("latest_episodes", "Ultimi episodi", normalizeTitles(latestAnimes, SHELF_CAP)),
                Triple("featured", "In evidenza", normalizeTitles(carousel, SHELF_CAP)),
                Triple("top_week", "Più visti della settimana", normalizeTitles(topWeek, SHELF_CAP)),
                Triple("latest_added", "Aggiunti di recente", normalizeTitles(latestAdded, SHELF_CAP)),
                Triple("upcoming", "In arrivo", normalizeTitles(upcoming, SHELF_CAP))
            )
            for ((key, title, items) in candidates) {
                if (items.isNotEmpty()) {
                    result.add(Shelf(key = key, title = title, items = items))
                }
            }
            result
        } catch (e: Exception) {
            return@withContext emptyList()
        }

        if (shelves.isNotEmpty()) {
            shelfCache[targetHost] = Pair(now + SHELF_TTL_MS, shelves)
        }
        shelves
    }

    suspend fun getTitle(
        animeId: String,
        host: String = DEFAULT_HOST
    ): Pair<MediaTitle, List<MediaTitle>> = withContext(Dispatchers.IO) {
        val props = fetchProps(host, titlePath(animeId))
        val animeObj = props["anime"] as? JsonObject
            ?: throw RuntimeException("AnimeUnity: scheda di $animeId illeggibile")
        val item = normalizeTitle(animeObj)
            ?: throw RuntimeException("AnimeUnity: scheda di $animeId incompleta")
        val related = normalizeTitles(props["relatedAnimes"] as? JsonArray, SHELF_CAP)
        Pair(item, related)
    }

    fun parseEpisodeObject(raw: JsonObject): EpisodeInfo? {
        val id = raw["id"]?.jsonPrimitive?.longOrNull
            ?: raw["id"]?.jsonPrimitive?.contentOrNull?.toLongOrNull()
            ?: return null
        val number = raw["number"]?.jsonPrimitive?.contentOrNull?.trim().orEmpty().ifEmpty { "1" }
        val seq = raw["seq_number_start"]?.jsonPrimitive?.intOrNull
        val isFiller = raw["is_filler"]?.jsonPrimitive?.booleanOrNull == true

        // Visible video wins tie over hidden video in the same language; hidden videos are still kept
        // because AnimeUnity marks back-catalogue dubbed episodes as is_hidden=true while still playing them.
        val byLang = LinkedHashMap<String, Pair<Boolean, AnimeVideoVariant>>()
        val videosArr = raw["videos"] as? JsonArray
        if (videosArr != null) {
            for (el in videosArr) {
                val v = el as? JsonObject ?: continue
                val vid = v["id"]?.jsonPrimitive?.longOrNull
                    ?: v["id"]?.jsonPrimitive?.contentOrNull?.toLongOrNull()
                    ?: continue
                val lang = v["language"]?.jsonPrimitive?.contentOrNull?.trim()?.lowercase().orEmpty()
                if (lang.isEmpty()) continue
                val hidden = v["is_hidden"]?.jsonPrimitive?.booleanOrNull == true
                val runtime = v["runtime"]?.jsonPrimitive?.intOrNull
                val existing = byLang[lang]
                if (existing == null || (existing.first && !hidden)) {
                    byLang[lang] = Pair(hidden, AnimeVideoVariant(id = vid, language = lang, runtime = runtime))
                }
            }
        }

        val videos = byLang.values.map { it.second }
        val langs = videos.map { it.language }
        val durationMin = videos.firstOrNull()?.runtime?.let { if (it > 120) it / 60 else it }

        return EpisodeInfo(
            id = id,
            number = number,
            name = "Episodio $number",
            duration = durationMin,
            season = 1,
            seq = seq,
            isFiller = isFiller,
            videos = videos,
            languages = langs
        )
    }

    private fun fetchEpisodesPage(num: Int, start: Int?, host: String): JsonObject {
        val params = if (start != null) mapOf("start" to start.toString()) else emptyMap()
        val url = buildUrl(host, "/api/anime/$num/episodes", params)
        val headers = mapOf(
            "User-Agent" to HttpClientProvider.randomUserAgent(),
            "Accept" to "application/json"
        )
        HttpClientProvider.executeGet(url, headers).use { resp ->
            if (resp.code == 404) {
                throw NoSuchElementException("Anime $num non trovato")
            }
            if (!resp.isSuccessful) {
                throw RuntimeException("AnimeUnity episodes API fallita: HTTP ${resp.code}")
            }
            return json.parseToJsonElement(resp.body?.string().orEmpty()).jsonObject
        }
    }

    private fun fetchEpisodesWithRedirect(animeId: String, start: Int?, host: String): Pair<Int, JsonObject> {
        val initialNum = parseId(animeId)
        val num = movedIds[initialNum] ?: initialNum
        return try {
            Pair(num, fetchEpisodesPage(num, start, host))
        } catch (e: NoSuchElementException) {
            val moved = resolveId(animeId, host)
            if (moved == num) throw e
            Pair(moved, fetchEpisodesPage(moved, start, host))
        }
    }

    suspend fun getEpisodes(animeId: String, host: String = DEFAULT_HOST): List<EpisodeInfo> =
        withContext(Dispatchers.IO) {
            val (num, first) = fetchEpisodesWithRedirect(animeId, null, host)
            val total = first["total"]?.jsonPrimitive?.intOrNull ?: 0
            val tabSize = first["tab_size"]?.jsonPrimitive?.intOrNull ?: 120

            val episodes = mutableListOf<EpisodeInfo>()
            val seen = mutableSetOf<Long>()

            fun takeBatch(batch: JsonArray?): Int {
                if (batch == null) return 0
                var added = 0
                for (el in batch) {
                    val obj = el as? JsonObject ?: continue
                    val ep = parseEpisodeObject(obj) ?: continue
                    if (ep.id !in seen) {
                        seen.add(ep.id)
                        episodes.add(ep)
                        added++
                    }
                }
                return added
            }

            takeBatch(first["episodes"] as? JsonArray)
            var start = first["start"]?.jsonPrimitive?.intOrNull
                ?: first["offset"]?.jsonPrimitive?.intOrNull
                ?: 1

            for (i in 0 until MAX_EPISODE_PAGES) {
                if (total > 0 && episodes.size >= total) break
                val lastSeq = episodes.mapNotNull { it.seq }.maxOrNull()
                start = if (lastSeq != null && lastSeq >= start) lastSeq + 1 else start + tabSize
                val nextPage = fetchEpisodesPage(num, start, host)
                val added = takeBatch(nextPage["episodes"] as? JsonArray)
                if (added == 0) break
            }
            episodes
        }

    suspend fun findEpisode(
        animeId: String,
        number: String,
        host: String = DEFAULT_HOST,
        hintSeq: Int? = null
    ): EpisodeInfo = withContext(Dispatchers.IO) {
        val wanted = number.trim()
        val guess = hintSeq ?: wanted.toDoubleOrNull()?.toInt()
        if (guess != null) {
            runCatching {
                val (_, page) = fetchEpisodesWithRedirect(animeId, guess.coerceAtLeast(1), host)
                val arr = page["episodes"] as? JsonArray
                arr?.forEach { el ->
                    val ep = (el as? JsonObject)?.let(::parseEpisodeObject)
                    if (ep != null && ep.number == wanted) return@withContext ep
                }
            }
        }
        getEpisodes(animeId, host).firstOrNull { it.number == wanted }
            ?: throw NoSuchElementException("Episodio $wanted non più presente su AnimeUnity")
    }

    fun getEpisodeLanguages(episode: EpisodeInfo?): AvailableTracks {
        val langs = episode?.languages?.takeIf { it.isNotEmpty() }
            ?: episode?.videos?.map { it.language }.orEmpty()
        return AvailableTracks(audio = langs.distinct(), subtitles = emptyList())
    }

    fun collectAvailableLanguages(title: MediaTitle, episodes: List<EpisodeInfo>): AvailableTracks {
        val langs = linkedSetOf<String>()
        title.languages.forEach { if (it.isNotBlank()) langs.add(it.lowercase()) }
        episodes.forEach { ep ->
            ep.languages.forEach { if (it.isNotBlank()) langs.add(it.lowercase()) }
            ep.videos.forEach { if (it.language.isNotBlank()) langs.add(it.language.lowercase()) }
        }
        if (langs.isEmpty()) {
            langs.add(if (title.dubbed) "ita" else "jpn")
        }
        return AvailableTracks(audio = langs.toList(), subtitles = emptyList())
    }

    fun offers(episode: EpisodeInfo, audioLanguages: List<String>): Boolean {
        val wanted = audioLanguages.map { it.trim().lowercase() }.filter { it.isNotEmpty() }.toSet()
        if (wanted.isEmpty()) return episode.videos.isNotEmpty()
        return episode.videos.any { it.language.lowercase() in wanted }
    }

    fun pickVideo(
        episode: EpisodeInfo,
        audioLanguages: List<String>,
        strict: Boolean = false
    ): AnimeVideoVariant {
        val byLang = episode.videos.associateBy { it.language.lowercase() }
        val wanted = audioLanguages
            .map { it.trim().lowercase() }
            .filter { it.isNotEmpty() }
            .distinct()
            .sortedBy { it != "ita" }

        for (lang in wanted) {
            byLang[lang]?.let { return it }
        }
        if (strict || episode.videos.isEmpty()) {
            throw MissingAudioTrackException(
                language = wanted.firstOrNull() ?: "?",
                available = byLang.keys.toList()
            )
        }
        return byLang["ita"] ?: episode.videos.first()
    }

    private fun fetchVideoEmbedUrl(animeId: String, videoId: Long, host: String): String {
        val props = fetchProps(host, "${titlePath(animeId)}/$videoId")
        val servedId = (props["video"] as? JsonObject)?.get("id")?.jsonPrimitive?.contentOrNull
        if (servedId != null && servedId != videoId.toString()) {
            throw RuntimeException("AnimeUnity ha servito il video $servedId invece di $videoId")
        }
        val embedUrl = props["embedUrl"]?.jsonPrimitive?.contentOrNull?.trim().orEmpty()
        if (!embedUrl.startsWith("http")) {
            throw RuntimeException("embedUrl inatteso da AnimeUnity: ${embedUrl.take(100)}")
        }
        return embedUrl
    }

    suspend fun resolveAnimeEpisodeStream(
        animeId: String,
        episode: EpisodeInfo,
        audioLanguages: List<String> = listOf("ita"),
        host: String = DEFAULT_HOST,
        videoHostOverride: String = "",
        strictAudio: Boolean = false
    ): StreamSource = withContext(Dispatchers.IO) {
        val targetHost = cleanHost(host)
        val resolvedEp = if (episode.videos.isNotEmpty()) {
            episode
        } else {
            findEpisode(animeId, episode.number, targetHost, episode.seq)
        }
        val videoVariant = pickVideo(resolvedEp, audioLanguages, strict = strictAudio)
        val rawEmbedUrl = fetchVideoEmbedUrl(animeId, videoVariant.id, targetHost)
        val embedUrl = VixcloudParser.applyVideoHost(rawEmbedUrl, videoHostOverride)
        val scriptText = VixcloudParser.fetchVixcloudEmbedScript(embedUrl, referer = "https://$targetHost/")
        val (video, params) = VixcloudParser.parseEmbedContent(scriptText, embedUrl)
        val m3u8Url = VixcloudParser.buildM3u8Url(video, params)
        val keyHex = VixcloudParser.fetchM3u8KeyHex(video, embedUrl)
        StreamSource(
            m3u8Url = m3u8Url,
            keyHex = keyHex,
            referer = embedUrl,
            provider = "vixcloud"
        )
    }

    suspend fun verifyAnimeUnity(host: String) = withContext(Dispatchers.IO) {
        val targetHost = cleanHost(host)
        val html = try {
            HttpClientProvider.executeGet("https://$targetHost/").use { resp ->
                if (!resp.isSuccessful) {
                    throw RuntimeException("$targetHost non raggiungibile: HTTP ${resp.code}")
                }
                resp.body?.string().orEmpty()
            }
        } catch (e: RuntimeException) {
            throw e
        } catch (e: Exception) {
            throw RuntimeException("$targetHost non raggiungibile: ${e.message}")
        }
        if ("animeunity" !in html.lowercase()) {
            throw RuntimeException("$targetHost risponde, ma non sembra AnimeUnity")
        }
        try {
            StreamingCommunityClient.parseDataPage(html)
        } catch (e: Exception) {
            throw RuntimeException("$targetHost risponde, ma non con la nuova versione di AnimeUnity (Inertia)")
        }
    }
}
