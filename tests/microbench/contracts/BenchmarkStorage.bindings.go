// Code generated - DO NOT EDIT.
// This file is a generated binding and any manual changes will be lost.

package contracts

import (
	"errors"
	"math/big"
	"strings"

	ethereum "github.com/ava-labs/libevm"
	"github.com/ava-labs/libevm/accounts/abi"
	"github.com/ava-labs/libevm/accounts/abi/bind"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/event"
)

// Reference imports to suppress errors if they are not otherwise used.
var (
	_ = errors.New
	_ = big.NewInt
	_ = strings.NewReader
	_ = ethereum.NotFound
	_ = bind.Bind
	_ = common.Big1
	_ = types.BloomLookup
	_ = event.NewSubscription
	_ = abi.ConvertType
)

// BenchmarkStorageMetaData contains all meta data concerning the BenchmarkStorage contract.
var BenchmarkStorageMetaData = &bind.MetaData{
	ABI: "[{\"inputs\":[{\"internalType\":\"uint256[]\",\"name\":\"slotIds\",\"type\":\"uint256[]\"}],\"name\":\"hashSlots\",\"outputs\":[],\"stateMutability\":\"payable\",\"type\":\"function\"},{\"inputs\":[{\"internalType\":\"uint256[]\",\"name\":\"slotIds\",\"type\":\"uint256[]\"}],\"name\":\"readSlots\",\"outputs\":[{\"internalType\":\"uint256\",\"name\":\"sum\",\"type\":\"uint256\"}],\"stateMutability\":\"payable\",\"type\":\"function\"},{\"inputs\":[{\"internalType\":\"uint256[]\",\"name\":\"slotIds\",\"type\":\"uint256[]\"},{\"internalType\":\"uint256\",\"name\":\"value\",\"type\":\"uint256\"}],\"name\":\"writeSlots\",\"outputs\":[],\"stateMutability\":\"payable\",\"type\":\"function\"}]",
	Bin: "0x6080604052348015600e575f5ffd5b506103f48061001c5f395ff3fe608060405260043610610033575f3560e01c80636e3742541461003757806379f2ffc614610067578063e079e4a314610083575b5f5ffd5b610051600480360381019061004c9190610208565b61009f565b60405161005e919061026b565b60405180910390f35b610081600480360381019061007c91906102ae565b6100fb565b005b61009d60048036038101906100989190610208565b610149565b005b5f5f5f90505b838390508110156100f4575f5f8585848181106100c5576100c461030b565b5b9050602002013581526020019081526020015f2054826100e59190610365565b915080806001019150506100a5565b5092915050565b5f5f90505b83839050811015610143575f84848381811061011f5761011e61030b565b5b905060200201359050805f525f6020528260405f2055508080600101915050610100565b50505050565b5f5f90505b8282905081101561019a575f83838381811061016d5761016c61030b565b5b905060200201359050805f525f60205260405f2080545f5260205f2081555050808060010191505061014e565b505050565b5f5ffd5b5f5ffd5b5f5ffd5b5f5ffd5b5f5ffd5b5f5f83601f8401126101c8576101c76101a7565b5b8235905067ffffffffffffffff8111156101e5576101e46101ab565b5b602083019150836020820283011115610201576102006101af565b5b9250929050565b5f5f6020838503121561021e5761021d61019f565b5b5f83013567ffffffffffffffff81111561023b5761023a6101a3565b5b610247858286016101b3565b92509250509250929050565b5f819050919050565b61026581610253565b82525050565b5f60208201905061027e5f83018461025c565b92915050565b61028d81610253565b8114610297575f5ffd5b50565b5f813590506102a881610284565b92915050565b5f5f5f604084860312156102c5576102c461019f565b5b5f84013567ffffffffffffffff8111156102e2576102e16101a3565b5b6102ee868287016101b3565b935093505060206103018682870161029a565b9150509250925092565b7f4e487b71000000000000000000000000000000000000000000000000000000005f52603260045260245ffd5b7f4e487b71000000000000000000000000000000000000000000000000000000005f52601160045260245ffd5b5f61036f82610253565b915061037a83610253565b925082820190508082111561039257610391610338565b5b9291505056fea2646970667358221220f3b463d97345e20b5cabf3e56b9698187073e5934bbe9552d985bf25bf3f2e8264736f6c637828302e382e33352d646576656c6f702e323032362e342e32392b636f6d6d69742e64356366616130300059",
}

// BenchmarkStorageABI is the input ABI used to generate the binding from.
// Deprecated: Use BenchmarkStorageMetaData.ABI instead.
var BenchmarkStorageABI = BenchmarkStorageMetaData.ABI

// BenchmarkStorageBin is the compiled bytecode used for deploying new contracts.
// Deprecated: Use BenchmarkStorageMetaData.Bin instead.
var BenchmarkStorageBin = BenchmarkStorageMetaData.Bin

// DeployBenchmarkStorage deploys a new Ethereum contract, binding an instance of BenchmarkStorage to it.
func DeployBenchmarkStorage(auth *bind.TransactOpts, backend bind.ContractBackend) (common.Address, *types.Transaction, *BenchmarkStorage, error) {
	parsed, err := BenchmarkStorageMetaData.GetAbi()
	if err != nil {
		return common.Address{}, nil, nil, err
	}
	if parsed == nil {
		return common.Address{}, nil, nil, errors.New("GetABI returned nil")
	}

	address, tx, contract, err := bind.DeployContract(auth, *parsed, common.FromHex(BenchmarkStorageBin), backend)
	if err != nil {
		return common.Address{}, nil, nil, err
	}
	return address, tx, &BenchmarkStorage{BenchmarkStorageCaller: BenchmarkStorageCaller{contract: contract}, BenchmarkStorageTransactor: BenchmarkStorageTransactor{contract: contract}, BenchmarkStorageFilterer: BenchmarkStorageFilterer{contract: contract}}, nil
}

// BenchmarkStorage is an auto generated Go binding around an Ethereum contract.
type BenchmarkStorage struct {
	BenchmarkStorageCaller     // Read-only binding to the contract
	BenchmarkStorageTransactor // Write-only binding to the contract
	BenchmarkStorageFilterer   // Log filterer for contract events
}

// BenchmarkStorageCaller is an auto generated read-only Go binding around an Ethereum contract.
type BenchmarkStorageCaller struct {
	contract *bind.BoundContract // Generic contract wrapper for the low level calls
}

// BenchmarkStorageTransactor is an auto generated write-only Go binding around an Ethereum contract.
type BenchmarkStorageTransactor struct {
	contract *bind.BoundContract // Generic contract wrapper for the low level calls
}

// BenchmarkStorageFilterer is an auto generated log filtering Go binding around an Ethereum contract events.
type BenchmarkStorageFilterer struct {
	contract *bind.BoundContract // Generic contract wrapper for the low level calls
}

// BenchmarkStorageSession is an auto generated Go binding around an Ethereum contract,
// with pre-set call and transact options.
type BenchmarkStorageSession struct {
	Contract     *BenchmarkStorage // Generic contract binding to set the session for
	CallOpts     bind.CallOpts     // Call options to use throughout this session
	TransactOpts bind.TransactOpts // Transaction auth options to use throughout this session
}

// BenchmarkStorageCallerSession is an auto generated read-only Go binding around an Ethereum contract,
// with pre-set call options.
type BenchmarkStorageCallerSession struct {
	Contract *BenchmarkStorageCaller // Generic contract caller binding to set the session for
	CallOpts bind.CallOpts           // Call options to use throughout this session
}

// BenchmarkStorageTransactorSession is an auto generated write-only Go binding around an Ethereum contract,
// with pre-set transact options.
type BenchmarkStorageTransactorSession struct {
	Contract     *BenchmarkStorageTransactor // Generic contract transactor binding to set the session for
	TransactOpts bind.TransactOpts           // Transaction auth options to use throughout this session
}

// BenchmarkStorageRaw is an auto generated low-level Go binding around an Ethereum contract.
type BenchmarkStorageRaw struct {
	Contract *BenchmarkStorage // Generic contract binding to access the raw methods on
}

// BenchmarkStorageCallerRaw is an auto generated low-level read-only Go binding around an Ethereum contract.
type BenchmarkStorageCallerRaw struct {
	Contract *BenchmarkStorageCaller // Generic read-only contract binding to access the raw methods on
}

// BenchmarkStorageTransactorRaw is an auto generated low-level write-only Go binding around an Ethereum contract.
type BenchmarkStorageTransactorRaw struct {
	Contract *BenchmarkStorageTransactor // Generic write-only contract binding to access the raw methods on
}

// NewBenchmarkStorage creates a new instance of BenchmarkStorage, bound to a specific deployed contract.
func NewBenchmarkStorage(address common.Address, backend bind.ContractBackend) (*BenchmarkStorage, error) {
	contract, err := bindBenchmarkStorage(address, backend, backend, backend)
	if err != nil {
		return nil, err
	}
	return &BenchmarkStorage{BenchmarkStorageCaller: BenchmarkStorageCaller{contract: contract}, BenchmarkStorageTransactor: BenchmarkStorageTransactor{contract: contract}, BenchmarkStorageFilterer: BenchmarkStorageFilterer{contract: contract}}, nil
}

// NewBenchmarkStorageCaller creates a new read-only instance of BenchmarkStorage, bound to a specific deployed contract.
func NewBenchmarkStorageCaller(address common.Address, caller bind.ContractCaller) (*BenchmarkStorageCaller, error) {
	contract, err := bindBenchmarkStorage(address, caller, nil, nil)
	if err != nil {
		return nil, err
	}
	return &BenchmarkStorageCaller{contract: contract}, nil
}

// NewBenchmarkStorageTransactor creates a new write-only instance of BenchmarkStorage, bound to a specific deployed contract.
func NewBenchmarkStorageTransactor(address common.Address, transactor bind.ContractTransactor) (*BenchmarkStorageTransactor, error) {
	contract, err := bindBenchmarkStorage(address, nil, transactor, nil)
	if err != nil {
		return nil, err
	}
	return &BenchmarkStorageTransactor{contract: contract}, nil
}

// NewBenchmarkStorageFilterer creates a new log filterer instance of BenchmarkStorage, bound to a specific deployed contract.
func NewBenchmarkStorageFilterer(address common.Address, filterer bind.ContractFilterer) (*BenchmarkStorageFilterer, error) {
	contract, err := bindBenchmarkStorage(address, nil, nil, filterer)
	if err != nil {
		return nil, err
	}
	return &BenchmarkStorageFilterer{contract: contract}, nil
}

// bindBenchmarkStorage binds a generic wrapper to an already deployed contract.
func bindBenchmarkStorage(address common.Address, caller bind.ContractCaller, transactor bind.ContractTransactor, filterer bind.ContractFilterer) (*bind.BoundContract, error) {
	parsed, err := BenchmarkStorageMetaData.GetAbi()
	if err != nil {
		return nil, err
	}
	return bind.NewBoundContract(address, *parsed, caller, transactor, filterer), nil
}

// Call invokes the (constant) contract method with params as input values and
// sets the output to result. The result type might be a single field for simple
// returns, a slice of interfaces for anonymous returns and a struct for named
// returns.
func (_BenchmarkStorage *BenchmarkStorageRaw) Call(opts *bind.CallOpts, result *[]interface{}, method string, params ...interface{}) error {
	return _BenchmarkStorage.Contract.BenchmarkStorageCaller.contract.Call(opts, result, method, params...)
}

// Transfer initiates a plain transaction to move funds to the contract, calling
// its default method if one is available.
func (_BenchmarkStorage *BenchmarkStorageRaw) Transfer(opts *bind.TransactOpts) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.BenchmarkStorageTransactor.contract.Transfer(opts)
}

// Transact invokes the (paid) contract method with params as input values.
func (_BenchmarkStorage *BenchmarkStorageRaw) Transact(opts *bind.TransactOpts, method string, params ...interface{}) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.BenchmarkStorageTransactor.contract.Transact(opts, method, params...)
}

// Call invokes the (constant) contract method with params as input values and
// sets the output to result. The result type might be a single field for simple
// returns, a slice of interfaces for anonymous returns and a struct for named
// returns.
func (_BenchmarkStorage *BenchmarkStorageCallerRaw) Call(opts *bind.CallOpts, result *[]interface{}, method string, params ...interface{}) error {
	return _BenchmarkStorage.Contract.contract.Call(opts, result, method, params...)
}

// Transfer initiates a plain transaction to move funds to the contract, calling
// its default method if one is available.
func (_BenchmarkStorage *BenchmarkStorageTransactorRaw) Transfer(opts *bind.TransactOpts) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.contract.Transfer(opts)
}

// Transact invokes the (paid) contract method with params as input values.
func (_BenchmarkStorage *BenchmarkStorageTransactorRaw) Transact(opts *bind.TransactOpts, method string, params ...interface{}) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.contract.Transact(opts, method, params...)
}

// HashSlots is a paid mutator transaction binding the contract method 0xe079e4a3.
//
// Solidity: function hashSlots(uint256[] slotIds) payable returns()
func (_BenchmarkStorage *BenchmarkStorageTransactor) HashSlots(opts *bind.TransactOpts, slotIds []*big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.contract.Transact(opts, "hashSlots", slotIds)
}

// HashSlots is a paid mutator transaction binding the contract method 0xe079e4a3.
//
// Solidity: function hashSlots(uint256[] slotIds) payable returns()
func (_BenchmarkStorage *BenchmarkStorageSession) HashSlots(slotIds []*big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.HashSlots(&_BenchmarkStorage.TransactOpts, slotIds)
}

// HashSlots is a paid mutator transaction binding the contract method 0xe079e4a3.
//
// Solidity: function hashSlots(uint256[] slotIds) payable returns()
func (_BenchmarkStorage *BenchmarkStorageTransactorSession) HashSlots(slotIds []*big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.HashSlots(&_BenchmarkStorage.TransactOpts, slotIds)
}

// ReadSlots is a paid mutator transaction binding the contract method 0x6e374254.
//
// Solidity: function readSlots(uint256[] slotIds) payable returns(uint256 sum)
func (_BenchmarkStorage *BenchmarkStorageTransactor) ReadSlots(opts *bind.TransactOpts, slotIds []*big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.contract.Transact(opts, "readSlots", slotIds)
}

// ReadSlots is a paid mutator transaction binding the contract method 0x6e374254.
//
// Solidity: function readSlots(uint256[] slotIds) payable returns(uint256 sum)
func (_BenchmarkStorage *BenchmarkStorageSession) ReadSlots(slotIds []*big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.ReadSlots(&_BenchmarkStorage.TransactOpts, slotIds)
}

// ReadSlots is a paid mutator transaction binding the contract method 0x6e374254.
//
// Solidity: function readSlots(uint256[] slotIds) payable returns(uint256 sum)
func (_BenchmarkStorage *BenchmarkStorageTransactorSession) ReadSlots(slotIds []*big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.ReadSlots(&_BenchmarkStorage.TransactOpts, slotIds)
}

// WriteSlots is a paid mutator transaction binding the contract method 0x79f2ffc6.
//
// Solidity: function writeSlots(uint256[] slotIds, uint256 value) payable returns()
func (_BenchmarkStorage *BenchmarkStorageTransactor) WriteSlots(opts *bind.TransactOpts, slotIds []*big.Int, value *big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.contract.Transact(opts, "writeSlots", slotIds, value)
}

// WriteSlots is a paid mutator transaction binding the contract method 0x79f2ffc6.
//
// Solidity: function writeSlots(uint256[] slotIds, uint256 value) payable returns()
func (_BenchmarkStorage *BenchmarkStorageSession) WriteSlots(slotIds []*big.Int, value *big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.WriteSlots(&_BenchmarkStorage.TransactOpts, slotIds, value)
}

// WriteSlots is a paid mutator transaction binding the contract method 0x79f2ffc6.
//
// Solidity: function writeSlots(uint256[] slotIds, uint256 value) payable returns()
func (_BenchmarkStorage *BenchmarkStorageTransactorSession) WriteSlots(slotIds []*big.Int, value *big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.WriteSlots(&_BenchmarkStorage.TransactOpts, slotIds, value)
}
