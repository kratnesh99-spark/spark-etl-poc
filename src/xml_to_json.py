import xmltodict
import json
import sys
import os

def convert_xml_to_json(xml_file, json_file):
    # Read XML file
    with open(xml_file, "r", encoding="utf-8") as f:
        xml_data = f.read()

    # Convert XML → dict → JSON
    parsed_dict = xmltodict.parse(xml_data)
    json_data = json.dumps(parsed_dict, indent=4)

    # Write JSON output
    with open(json_file, "w", encoding="utf-8") as f:
        f.write(json_data)

    print(f"Converted {xml_file} -> {json_file}")

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python xml_to_json.py <input.xml> <output.json>")
    else:
        xml_file = sys.argv[1]
        json_file = sys.argv[2]

        # Ensure path exists
        if not os.path.exists(xml_file):
            print(f"Error: {xml_file} not found")
        else:
            convert_xml_to_json(xml_file, json_file)
