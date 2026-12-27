import json
from .config import Setting, SettingsList, JSON_PATH


def assign_setting_indexes(data):
    """Persist indexes without renumbering other tags when settings are added."""
    used = {}
    for entry in data:
        if 'index' not in entry:
            continue
        index = entry['index']
        if entry.get('default_value') is None and not entry.get('default_function', False):
            raise ValueError(f"Non-generic setting {entry['name']} cannot have an index")
        if type(index) is not int or index < 0:
            raise ValueError(f"Invalid setting index for {entry['name']}: {index}")
        if index in used:
            raise ValueError(
                f"Duplicate setting index {index} for {used[index]} and {entry['name']}; "
                "remove the new setting's index and regenerate"
            )
        used[index] = entry['name']
    next_index = max(used, default=-1) + 1
    for entry in data:
        if 'index' not in entry and (entry.get('default_value') is not None or entry.get('default_function', False)):
            entry['index'] = next_index
            next_index += 1


# sort settings in json by name
def sort_json_data(path):
    with open(path, 'r') as file:
        data = json.load(file)
    sorted_data = sorted(data, key=lambda x: x['name'])
    assign_setting_indexes(sorted_data)
    with open(path, 'w') as file:
        json.dump(sorted_data, file, indent=4)
    return sorted_data


# parse json data and stores each entry as a settings object in the global list SettingsList
def add_all_settings_to_global_list():
    valid_entries = [
        'name',
        'description',
        'type',
        'scope',
        'internal_setting',
        'on_callbacks',
        'custom_implementation',
        'struct',
        'aliases',
        'default_scope',
        'default_value',
        'default_function',
        'conditional_defaults',
        'is_debug',
        'is_deprecated',
        'index',
        'section',
    ]

    print(f"Parsing and sorting the settings data in {JSON_PATH}")
    clear_global_settings_list()
    json_data = sort_json_data(JSON_PATH)
    # store all the settings in the SettingsList
    for entry in json_data:
        for field_entry in entry:
            if field_entry not in valid_entries:
                raise ValueError(
                    f"Found entry unexpected entry \"{field_entry}\" in setting, expected entry to be in {', '.join(valid_entries)}"
                )
        setting = Setting(
            name=entry['name'],
            description=entry['description'],
            sql_type=entry['type'],
            internal_setting=entry.get('internal_setting', entry['name']),
            scope=entry.get('scope', None),
            struct_name=entry.get('struct', ''),
            on_callbacks=entry.get('on_callbacks', []),
            custom_implementation=entry.get('custom_implementation', False),
            aliases=entry.get('aliases', []),
            default_scope=entry.get('default_scope', None),
            default_value=entry.get('default_value', None),
            default_function=entry.get('default_function', False),
            conditional_defaults=entry.get('conditional_defaults', None),
            is_debug=entry.get('is_debug', False),
            is_deprecated=entry.get('is_deprecated', False),
            index=entry.get('index'),
            section=entry.get('section'),
        )
        SettingsList.append(setting)


def clear_global_settings_list():
    SettingsList.clear()
