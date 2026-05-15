import xml.etree.ElementTree as ET

tree = ET.parse(r"C:\Users\hp\spark-etl-poc\data\products.xml")
root = tree.getroot()

tags = set([elem.tag for elem in root.iter()])
print(tags)
