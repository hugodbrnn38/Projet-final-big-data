from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
from commun import MODELE

spark = SparkSession.builder \
    .appName("P3_Test_Chargement_Modele_M6") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

try:
    print("\n========== TEST MODELE M6 ==========")
    print("Version Spark :", spark.version)
    print("Chemin du modele :", MODELE)

    modele = PipelineModel.load(MODELE)

    print("\nChargement du modele : OK")
    print("Nombre de composants :", len(modele.stages))

    for i, stage in enumerate(modele.stages):
        print(f"Composant {i + 1} : {type(stage).__name__}")

    arbre = modele.stages[-1]

    print("\n========== ARBRE DE DECISION ==========")
    print("Profondeur :", arbre.depth)
    print("Nombre de noeuds :", arbre.numNodes)
    print("Nombre de classes :", arbre.numClasses)
    print("Nombre de variables :", arbre.numFeatures)

    print("\n========== STRUCTURE DE L'ARBRE ==========")
    print(arbre.toDebugString)

    print("\nTEST DE CHARGEMENT : REUSSI")

finally:
    spark.stop()
