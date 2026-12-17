from collections import Counter

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession, functions as F


SOURCE = "hdfs://localhost:9000/practice-4/iris.csv"
SPECIES = ["Iris-setosa", "Iris-versicolor", "Iris-virginica"]
COLORS = ["#087C86", "#E78619", "#6F49B7"]


def plot_iris(rows):
    fig, ax = plt.subplots(figsize=(12, 7), dpi=120)
    fig.subplots_adjust(left=0.1, right=0.97, top=0.77, bottom=0.22)
    fig.suptitle("Классификация ирисов Фишера", y=0.94, fontsize=23, weight="bold")
    fig.text(0.5, 0.83, "Заливка — истинный вид, обводка — прогноз модели",
             ha="center", fontsize=16)
    ax.set_axisbelow(True)
    ax.grid(color="#DEE4E8")
    ax.spines[["top", "right"]].set_visible(False)
    ax.tick_params(labelsize=13)
    ax.set_xlabel("Длина чашелистика, см", fontsize=15, labelpad=8)
    ax.set_ylabel("Ширина чашелистика, см", fontsize=15, labelpad=10)
    ax.scatter(
        [r.SepalLengthCm for r in rows], [r.SepalWidthCm for r in rows],
        facecolors=[COLORS[int(r.label)] for r in rows],
        edgecolors=[COLORS[int(r.prediction)] for r in rows],
        s=175, linewidths=3,
    )
    counts = Counter((r.SepalLengthCm, r.SepalWidthCm) for r in rows)
    for point, count in counts.items():
        if count > 1:
            ax.annotate(f"×{count}", point, xytext=(11, 0), textcoords="offset points",
                        fontsize=12, va="center")
    for name, color in zip(SPECIES, COLORS):
        ax.scatter([], [], color=color, label=name, s=145)
    fig.legend(loc="lower center", ncol=3, fontsize=15, frameon=False,
               handletextpad=0.3, borderaxespad=1.2)
    fig.savefig("iris.png")
    plt.close(fig)


def classify(spark):
    print("Источник:", SOURCE)
    iris = spark.read.csv(SOURCE, header=True, inferSchema=True).select(
        "Id", "SepalLengthCm", "SepalWidthCm", "Species"
    )
    iris = iris.withColumn(
        "label",
        F.when(F.col("Species") == SPECIES[0], 0.0)
         .when(F.col("Species") == SPECIES[1], 1.0)
         .when(F.col("Species") == SPECIES[2], 2.0),
    )
    assembler = VectorAssembler(
        inputCols=["SepalLengthCm", "SepalWidthCm"], outputCol="features"
    )
    shuffled = assembler.transform(iris).orderBy(F.rand(seed=42)).cache()
    train, test = shuffled.randomSplit([0.8, 0.2], seed=42)
    model = LogisticRegression(family="multinomial").fit(train)
    predictions = model.transform(test).cache()
    evaluator = MulticlassClassificationEvaluator(metricName="accuracy")
    accuracy = evaluator.evaluate(predictions)
    rows = predictions.select(
        "Id", "SepalLengthCm", "SepalWidthCm", "label", "prediction"
    ).orderBy("Id").collect()
    correct = sum(r.label == r.prediction for r in rows)
    print(f"Обучение: {train.count()}    Тест: {len(rows)}")
    print("Признаки: SepalLengthCm, SepalWidthCm")
    print("Ошибки классификации на тестовой выборке")
    print(" Id    Длина    Ширина    Истинный вид        Прогноз")
    for r in rows:
        if r.label == r.prediction:
            continue
        print(f"{r.Id:3}    {r.SepalLengthCm:5.1f}    {r.SepalWidthCm:6.1f}    "
              f"{SPECIES[int(r.label)]:20}{SPECIES[int(r.prediction)]}")
    print(f"Верно: {correct} из {len(rows)}    Accuracy = {accuracy:.2%}")
    plot_iris(rows)
    print("Точечная диаграмма сохранена в iris.png")


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Fisher Iris").getOrCreate()
    try:
        print("Spark Master:", spark.sparkContext.master)
        classify(spark)
    finally:
        spark.stop()
