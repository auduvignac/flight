package com.emiasd.flight.join

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

import java.sql.Timestamp

object BuildJT {

  // ============================================================
  // 1) Pré-agrégation météo : 1 observation par (airport_id, heure)
  // ============================================================
  private def buildWeatherPerHour(
    weatherSlim: DataFrame,
    toleranceMin: Int
  ): DataFrame = {

    val tolSeconds = toleranceMin * 60

    // On bucketise les observations à l'heure la plus proche
    val wxWithHour = weatherSlim
      .withColumn("obs_hour", date_trunc("HOUR", col("obs_utc")))
      .withColumn(
        "abs_diff_sec",
        abs(col("obs_utc").cast("long") - col("obs_hour").cast("long"))
      )

    // Pour chaque (airport_id, obs_hour) on garde l'observation la plus proche
    val w = Window
      .partitionBy(col("airport_id"), col("obs_hour"))
      .orderBy(col("abs_diff_sec").asc)

    val wxHourly = wxWithHour
      .withColumn("rn", row_number().over(w))
      .filter(col("rn") === 1 && col("abs_diff_sec") <= lit(tolSeconds))
      .drop("rn", "abs_diff_sec")
      // Layout optimisé pour faciliter le stockage et la lecture future
      // Note : Le sortWithinPartitions est utile pour la compression Parquet/Disk
      .repartition(col("airport_id"))
      .sortWithinPartitions(col("airport_id"), col("obs_hour"))
      .persist(StorageLevel.MEMORY_AND_DISK)

    wxHourly
  }

  // ============================================================
  // 2) Attache une timeline météo horaire (13 points) à un DF de vols
  //    OPTIMISATION CLES : "Skinny DataFrame" + "Broadcast Join"
  // ============================================================
  private def attachWeatherTimeline(
    fBase: DataFrame,
    wxHourly: DataFrame,
    airportColInF: String,
    tsColInF: String,
    prefix: String
  ): DataFrame = {

    val targetsColName = s"${prefix}_target_hours"
    val targetColName  = s"${prefix}_target_hour"
    val pointCol       = s"${prefix}_point"
    val outCol         = if (prefix == "o") "Wo" else "Wd"

    // ---------------------------------------------------------
    // A. SKINNY DATAFRAME : Optimisation Mémoire
    // On ne garde que la clé unique et les colonnes de jointure.
    // Cela évite de dupliquer les ~50 colonnes du vol x13 fois en RAM.
    // ---------------------------------------------------------
    val skinnyF = fBase.select(
      col("flight_key"),  // Clé unique indispensable pour la re-jointure
      col(airportColInF), // ID aéroport pour la jointure météo
      col(tsColInF)       // Timestamp pour calculer la grille
    )

    // ---------------------------------------------------------
    // B. EXPLOSION : Création de la grille temporelle (x13 lignes)
    // ---------------------------------------------------------
    val fWithGrid = skinnyF
      .withColumn(
        targetsColName,
        sequence(
          date_trunc("HOUR", col(tsColInF)) - expr("INTERVAL 12 HOURS"),
          date_trunc("HOUR", col(tsColInF)),
          expr("INTERVAL 1 HOURS")
        )
      )
      .withColumn(targetColName, explode(col(targetsColName)))
      .drop(targetsColName)

    // ---------------------------------------------------------
    // C. BROADCAST JOIN : Élimination du Shuffle sur les Vols
    // On force 'wxHourly' (petite table) à être diffusée sur tous les nœuds.
    // Les données de vols (lourdes) restent sur place -> Pas de saturation réseau.
    // ---------------------------------------------------------
    val fAliased  = fWithGrid.alias("f")
    val wxAliased = wxHourly.alias("w")

    val joined = fAliased.join(
      broadcast(wxAliased), // Force le Map-Side Join
      col(s"f.$airportColInF") === col("w.airport_id") &&
        col(s"f.$targetColName") === col("w.obs_hour"),
      "left"
    )

    // ---------------------------------------------------------
    // D. AGGRÉGATION LÉGÈRE
    // On construit la structure météo et on groupe par clé unique.
    // Comme flight_key est unique, chaque groupe fait exactement 13 lignes.
    // -> Zéro Data Skew -> Zéro OOM.
    // ---------------------------------------------------------
    val weatherStruct = struct(
      col(s"f.$targetColName").as(s"${prefix}_ts"),
      col("w.SkyCondition").as(s"${prefix}_sky"),
      col("w.WeatherType").as(s"${prefix}_wxType"),
      col("w.Visibility").cast("double").as(s"${prefix}_vis"),
      col("w.TempC").cast("double").as(s"${prefix}_tempC"),
      col("w.DewPointC").cast("double").as(s"${prefix}_dewC"),
      col("w.RelativeHumidity").cast("double").as(s"${prefix}_rh"),
      col("w.WindSpeedKt").cast("double").as(s"${prefix}_windKt"),
      col("w.WindDirection").cast("double").as(s"${prefix}_windDir"),
      col("w.Altimeter").cast("double").as(s"${prefix}_altim"),
      col("w.SeaLevelPressure").cast("double").as(s"${prefix}_slp"),
      col("w.StationPressure").cast("double").as(s"${prefix}_stnp"),
      col("w.HourlyPrecip").cast("double").as(s"${prefix}_precip")
    ).as(pointCol)

    val groupedVectors = joined
      .select(col("f.flight_key"), weatherStruct)
      .groupBy("flight_key") // GroupBy sur String unique = Très rapide
      .agg(
        sort_array(
          collect_list(col(pointCol)),
          asc = false // Ordre décroissant: ts, ts-1h, ..., ts-12h
        ).as(outCol)
      )

    // ---------------------------------------------------------
    // E. RE-JOIN FINAL
    // On rattache le vecteur météo calculé au vol complet d'origine.
    // ---------------------------------------------------------
    fBase.join(groupedVectors, "flight_key")
  }

  // ============================================================
  // 3) buildJT : façade simple (utilisée par JM)
  // ============================================================
  def buildJT(
    flightsEnriched: DataFrame,
    weatherSlim: DataFrame,
    thMinutes: Int,
    toleranceMin: Int = 20
  ): DataFrame = {
    val base = buildJTBase(flightsEnriched, weatherSlim, toleranceMin)
    attachLabel(base, thMinutes)
  }

  // ============================================================
  // 4) buildJTBase : pipeline commun vols/météo SANS seuil
  //    Version optimisée sans shuffle inutile avant les joins
  // ============================================================
  def buildJTBase(
    flightsEnriched: DataFrame,
    weatherSlim: DataFrame,
    toleranceMin: Int = 20
  ): DataFrame = {

    // 4.1 Filtre des vols avec timestamps complets + bornes temporelles
    val fWithBounds = flightsEnriched
      .filter(col("dep_ts_utc").isNotNull && col("arr_ts_utc").isNotNull)
      .withColumn(
        "dep_minus_12h",
        col("dep_ts_utc") - expr("INTERVAL 12 HOURS")
      )
      .withColumn(
        "arr_plus_12h",
        col("arr_ts_utc") + expr("INTERVAL 12 HOURS")
      )

    // Calcul des bornes globales pour filtrer la météo (Action au Driver)
    val boundsOpt = fWithBounds
      .agg(
        min(col("dep_minus_12h")).as("min_ts"),
        max(col("arr_plus_12h")).as("max_ts")
      )
      .collect()
      .headOption
      .flatMap { row =>
        val minTs = Option(row.getAs[Timestamp]("min_ts"))
        val maxTs = Option(row.getAs[Timestamp]("max_ts"))
        for {
          min <- minTs
          max <- maxTs
        } yield (min, max)
      }

    // On enlève les colonnes auxiliaires et on réduit aux colonnes nécessaires
    val f = fWithBounds
      .drop("dep_minus_12h", "arr_plus_12h")
      .select(
        col("origin_airport_id"),
        col("dest_airport_id"),
        col("dep_ts_utc"),
        col("arr_ts_utc"),
        col("ARR_DELAY_NEW"),
        col("WEATHER_DELAY"),
        col("NAS_DELAY"),
        col("NAS_WEATHER_DELAY"),
        col("OP_CARRIER_AIRLINE_ID"),
        col("FL_NUM"),
        col("FL_DATE"),
        col("CRS_DEP_TIME"),
        col("flight_key"),
        col("year"),
        col("month")
      )

    // 4.2 Pruning temporel de la météo
    val weatherPruned = boundsOpt.map { case (minTs, maxTs) =>
      weatherSlim.filter(col("obs_utc").between(lit(minTs), lit(maxTs)))
    }
      .getOrElse(weatherSlim)

    // 4.3 Pré-agrégation météo compacte
    val wxHourly = buildWeatherPerHour(weatherPruned, toleranceMin)

    // 4.4 Origine : Wo
    // NOTE: On a supprimé le .repartition(origin_airport_id) car inutile avec Broadcast Join
    val withWo = attachWeatherTimeline(
      f, // On passe f directement sans shuffle préalable
      wxHourly,
      airportColInF = "origin_airport_id",
      tsColInF = "dep_ts_utc",
      prefix = "o"
    )

    // 4.5 Destination : Wd
    // NOTE: Idem, pas de repartition
    val withWd = attachWeatherTimeline(
      withWo,
      wxHourly,
      airportColInF = "dest_airport_id",
      tsColInF = "arr_ts_utc",
      prefix = "d"
    )

    // 4.6 On peut libérer la météo agrégée à ce stade
    wxHourly.unpersist()

    withWd
  }

  // ============================================================
  // 5) attachLabel : applique le seuil de retard + struct F
  // ============================================================
  def attachLabel(jtBase: DataFrame, thMinutes: Int): DataFrame = {
    val withC = jtBase.withColumn(
      "C",
      when(col("ARR_DELAY_NEW") >= lit(thMinutes), lit(1)).otherwise(lit(0))
    )

    withC.select(
      struct(
        col("OP_CARRIER_AIRLINE_ID").as("carrier"),
        col("FL_NUM").as("flnum"),
        col("FL_DATE").as("date"),
        col("origin_airport_id"),
        col("dest_airport_id"),
        col("CRS_DEP_TIME").as("crs_dep_scheduled_hhmm"),
        col("dep_ts_utc"),
        col("arr_ts_utc"),
        col("ARR_DELAY_NEW").as("arr_delay_new"),
        col("WEATHER_DELAY").as("weather_delay"),
        col("NAS_DELAY").as("nas_delay"),
        col("NAS_WEATHER_DELAY").as("nas_weather_delay"),
        col("flight_key")
      ).as("F"),
      col("Wo"),
      col("Wd"),
      col("C"),
      col("year"),
      col("month")
    )
  }
}
